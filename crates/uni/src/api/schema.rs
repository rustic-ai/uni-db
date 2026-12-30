// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::api::Uni;
use crate::api::statement::StatementRun;
use std::path::Path;
use uni_common::core::names;
use uni_common::core::schema::{
    AnalyzerConfig, ConstraintDeclaration, ConstraintTarget, ConstraintType, DataType,
    DistanceMetric, EmbeddingConfig, FullTextIndexConfig, IndexDefinition, RedeclaredProperty,
    ScalarIndexConfig, ScalarIndexType, TokenizerConfig, VectorIndexConfig, VectorIndexType,
};
use uni_common::cypher_text::quote_identifier;
use uni_common::{Result, UniError};
use uni_store::runtime::RunningStatement;
use uni_store::storage::declared_values::DeclaredEntity;

/// Builder for defining and modifying the graph schema.
///
/// Use this builder to define labels, edge types, properties, and indexes.
/// Changes are batched and applied atomically when `.apply()` is called.
///
/// # Example
///
/// ```no_run
/// # async fn example(db: &uni_db::Uni) -> uni_db::Result<()> {
/// db.schema()
///     .label("Person")
///         .property("name", uni_db::DataType::String)
///         .property("age", uni_db::DataType::Int64)
///         .vector("embedding", 1536) // Adds property AND vector index
///         .index("name", uni_db::IndexType::Scalar(uni_db::ScalarType::BTree))
///     .edge_type("KNOWS", &["Person"], &["Person"])
///         .property("since", uni_db::DataType::Date)
///     .apply()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "schema builders do nothing until .apply() or .current() is called"]
pub struct SchemaBuilder<'a> {
    pub(crate) db: &'a Uni,
    pending: Vec<SchemaChange>,
}

pub enum SchemaChange {
    AddLabel {
        name: String,
        description: Option<String>,
    },
    AddProperty {
        label_or_type: String,
        name: String,
        data_type: DataType,
        nullable: bool,
        description: Option<String>,
    },
    AddIndex(IndexDefinition),
    AddEdgeType {
        name: String,
        from_labels: Vec<String>,
        to_labels: Vec<String>,
        description: Option<String>,
    },
    /// A UNIQUE constraint over `properties` of a label or an edge type,
    /// named `{target}_{properties}_unique` (the name Cypher
    /// `CREATE LABEL ... UNIQUE` gives). Applied after every other change of
    /// the batch, so it may name properties declared in the same batch; an
    /// equivalent constraint already recorded makes it a no-op.
    AddUniqueConstraint {
        target: ConstraintTarget,
        properties: Vec<String>,
    },
}

/// Stage an `AddProperty` change; shared by the identical `property` /
/// `property_nullable` / `property_described` methods on `LabelBuilder`
/// and `EdgeTypeBuilder`.
fn push_add_property(
    pending: &mut Vec<SchemaChange>,
    owner: &str,
    name: &str,
    data_type: DataType,
    nullable: bool,
    description: Option<String>,
) {
    pending.push(SchemaChange::AddProperty {
        label_or_type: owner.to_string(),
        name: name.to_string(),
        data_type,
        nullable,
        description,
    });
}

impl<'a> SchemaBuilder<'a> {
    pub fn new(db: &'a Uni) -> Self {
        Self {
            db,
            pending: Vec::new(),
        }
    }

    /// Get the current schema (read-only snapshot).
    pub fn current(&self) -> std::sync::Arc<uni_common::core::schema::Schema> {
        self.db.inner.schema.schema()
    }

    /// Add pre-built schema changes to this builder.
    pub fn with_changes(mut self, changes: Vec<SchemaChange>) -> Self {
        self.pending.extend(changes);
        self
    }

    /// Create a label (node type) in the schema.
    ///
    /// Labels can be **schemaless** (no properties defined) or **typed** (with properties).
    ///
    /// # Schemaless Labels
    ///
    /// Labels without property definitions support flexible, dynamic properties:
    /// - Properties not in schema are stored in `overflow_json` (JSONB binary)
    /// - Queries on overflow properties are automatically rewritten to JSONB functions
    /// - No schema migration needed to add new properties
    ///
    /// # Example: Schemaless Label
    ///
    /// ```ignore
    /// // Create label with no properties
    /// db.schema().label("Document").apply().await?;
    ///
    /// // Create with arbitrary properties
    /// db.execute("CREATE (:Document {title: 'Article', author: 'Alice', year: 2024})").await?;
    ///
    /// // Query works transparently (automatic query rewriting)
    /// db.query("MATCH (d:Document) WHERE d.author = 'Alice' RETURN d.title, d.year").await?;
    /// ```
    ///
    /// # Example: Typed Label with Overflow
    ///
    /// ```ignore
    /// // Define core properties in schema
    /// db.schema()
    ///     .label("Person")
    ///     .property("name", DataType::String)
    ///     .property("age", DataType::Int)
    ///     .apply().await?;
    ///
    /// // Can still add overflow properties dynamically
    /// db.execute("CREATE (:Person {name: 'Bob', age: 25, city: 'NYC'})").await?;
    /// //                                                   ^^^^^^^^^^^
    /// //                                                   overflow property
    ///
    /// // Query mixing schema and overflow properties
    /// db.query("MATCH (p:Person) WHERE p.name = 'Bob' AND p.city = 'NYC' RETURN p.age").await?;
    /// ```
    ///
    /// **Performance Note**: Schema properties use typed columns (faster filtering/sorting),
    /// while overflow properties use JSONB (flexible but slower). Use schema properties
    /// for core, frequently-queried fields.
    pub fn label(self, name: &str) -> LabelBuilder<'a> {
        LabelBuilder::new(self, name.to_string())
    }

    pub fn edge_type(self, name: &str, from: &[&str], to: &[&str]) -> EdgeTypeBuilder<'a> {
        EdgeTypeBuilder::new(
            self,
            name.to_string(),
            from.iter().map(|s| s.to_string()).collect(),
            to.iter().map(|s| s.to_string()).collect(),
        )
    }

    pub async fn apply(self) -> Result<()> {
        names::unjudged(self.apply_pending()).await
    }

    async fn apply_pending(self) -> Result<()> {
        self.forget_dropped().await?;
        // From the first look at the catalog to the last index: a snapshot
        // restore replaces both.
        let _change = self
            .db
            .inner
            .storage
            .store_states()
            .begin_change(None)
            .await?;
        let manager = &self.db.inner.schema;

        // Labels this batch adds to the catalog. Each may already hold
        // vertices created schemaless, flushed into the main table only, which
        // must be copied into the label's table once it is declared or a
        // label-scoped read stops seeing them (#304). The marker goes down
        // before the label enters the live catalog: any commit can save the
        // catalog from then on, and the marker is what lets the next open
        // finish a backfill a crash cut short.
        let new_labels: Vec<String> = {
            let schema = manager.schema();
            let mut names: Vec<String> = self
                .pending
                .iter()
                .filter_map(|change| match change {
                    SchemaChange::AddLabel { name, .. } if schema.resolve_label(name).is_none() => {
                        Some(name.clone())
                    }
                    _ => None,
                })
                .collect();
            names.sort();
            names.dedup();
            names
        };
        // Storage before catalog -- before the LIVE catalog, not merely before
        // the save below. Any commit saves a dirty catalog (`save_if_dirty`),
        // so a property declared in memory first could reach disk ahead of its
        // column, and a crash before the widening finished left the entity
        // unreadable. Each table is widened once, for every property this
        // batch declares that the catalog lacks, or re-declares with the type
        // it already has (which repairs a half-applied earlier declaration). A
        // conflicting re-declaration is left to `declare_property` to refuse.
        // See `StorageManager::widen_for_declared_properties`.
        let by_entity = {
            use std::collections::BTreeMap;
            let schema = manager.schema();
            let mut by_entity: BTreeMap<String, Vec<(String, DataType)>> = BTreeMap::new();
            for change in &self.pending {
                let SchemaChange::AddProperty {
                    label_or_type,
                    name,
                    data_type,
                    ..
                } = change
                else {
                    continue;
                };
                let conflicting = schema
                    .properties
                    .get(label_or_type)
                    .and_then(|props| props.get(name))
                    .is_some_and(|meta| meta.r#type != *data_type);
                if !conflicting {
                    by_entity
                        .entry(label_or_type.clone())
                        .or_default()
                        .push((name.clone(), data_type.clone()));
                }
            }
            by_entity
        };

        // Values the entities already hold must fit the types declared for
        // them, or the declaration would store them as NULL. All entities are
        // checked before any is widened, so a refusal leaves catalog, storage
        // and data exactly as they were. Committed unflushed values are
        // flushed first, to where the check (and the promotion and backfill
        // that convert them) read. From the check to the catalog change the
        // writer's declaration lock keeps commits out, so none can slip a
        // value past both the check and its own commit-time re-validation.
        // See `StorageManager::check_declared_values`.
        // A new label also gains what an edge type of its name declares.
        let gaining: Vec<String> = {
            let schema = manager.schema();
            let storage = &self.db.inner.storage;
            let inherits = |label: &&String| !storage.inherited_by_new_label(label).is_empty();
            by_entity
                .iter()
                .filter(|(entity, props)| {
                    let declared = schema.properties.get(entity.as_str());
                    props
                        .iter()
                        .any(|(name, _)| !declared.is_some_and(|p| p.contains_key(name)))
                })
                .map(|(entity, _)| entity)
                .chain(new_labels.iter().filter(inherits))
                .cloned()
                .collect()
        };
        let mut declaration_lock = match self.db.inner.writer.as_ref() {
            Some(writer) if !gaining.is_empty() => {
                let held = writer
                    .declaration_lock()
                    .await
                    .map_err(crate::api::storage_error)?;
                let entities: Vec<&str> = gaining.iter().map(String::as_str).collect();
                writer
                    .flush_before_declaration(&held, &entities)
                    .await
                    .map_err(crate::api::storage_error)?;
                Some(held)
            }
            _ => None,
        };
        let kind_of = {
            let schema = manager.schema();
            let new_edge_types: std::collections::HashSet<String> = self
                .pending
                .iter()
                .filter_map(|change| match change {
                    SchemaChange::AddEdgeType { name, .. } => Some(name.clone()),
                    _ => None,
                })
                .collect();
            let new_labels: std::collections::HashSet<String> =
                new_labels.iter().cloned().collect();
            move |entity: &str| {
                let is_label =
                    schema.resolve_label(entity).is_some() || new_labels.contains(entity);
                let is_type =
                    schema.resolve_edge_type(entity).is_some() || new_edge_types.contains(entity);
                if is_type && !is_label {
                    DeclaredEntity::EdgeType
                } else {
                    DeclaredEntity::Label
                }
            }
        };
        for (entity, properties) in &by_entity {
            self.db
                .inner
                .storage
                .check_declared_values(entity, kind_of(entity), properties)
                .await
                .map_err(crate::api::storage_error)?;
        }

        // The constraints this batch adds are checked against the rows their
        // targets already hold before anything is recorded or marked. The
        // dry run learns which they are, and the indexes added; nullability does
        // not affect them.
        let (added_constraints, declared_indexes) = {
            let base = manager.schema();
            let undecided = vec![None; self.pending.len()];
            let scratch = uni_common::core::schema::dry_run_draft(&base, |draft| {
                build_draft(draft, &self.pending, &undecided)
            })
            .map_err(schema_error)?;
            (base.constraints_added_in(&scratch), scratch.indexes)
        };
        if !added_constraints.is_empty() {
            self.db
                .inner
                .background_executor()
                .prepare_constraint_declaration(&mut declaration_lock, &added_constraints)
                .await
                .map_err(crate::api::storage_error)?;
        }

        for label in &new_labels {
            self.db
                .inner
                .storage
                .mark_label_backfill_pending(label)
                .await
                .map_err(crate::api::storage_error)?;
        }

        for (entity, properties) in &by_entity {
            self.db
                .inner
                .storage
                .widen_for_checked_properties(entity, kind_of(entity), properties)
                .await
                .map_err(UniError::Internal)?;
        }

        // A new property's nullability depends on whether rows exist that
        // cannot satisfy NOT NULL, which is an async count; decided here, for
        // every property the live catalog lacks, so the draft below is built
        // synchronously.
        let mut new_nullability: Vec<Option<bool>> = Vec::with_capacity(self.pending.len());
        {
            let schema = manager.schema();
            for change in &self.pending {
                let decided = match change {
                    SchemaChange::AddProperty {
                        label_or_type,
                        name,
                        nullable,
                        ..
                    } if schema.is_only_dropped(label_or_type)
                        || !schema
                            .properties
                            .get(label_or_type)
                            .is_some_and(|props| props.contains_key(name)) =>
                    {
                        // Unflushed rows exist too; see `existing_row_count`.
                        let l0 = self
                            .db
                            .inner
                            .writer
                            .as_ref()
                            .map(|w| w.committed_l0_context())
                            .unwrap_or_default();
                        Some(
                            self.db
                                .inner
                                .storage
                                .new_property_nullability(label_or_type, name, *nullable, &l0)
                                .await
                                .map_err(UniError::Internal)?,
                        )
                    }
                    _ => None,
                };
                new_nullability.push(decided);
            }
        }

        // What dropped indexes left in storage must not serve a new one. Those
        // recorded already are skipped.
        self.db
            .inner
            .storage
            .index_manager()
            .clear_leftovers(&declared_indexes)
            .await
            .map_err(crate::api::storage_error)?;

        // Every change is built on a draft and published together, after all
        // of them are accepted, storage is widened and the catalog is saved: a
        // change refused part-way leaves none of the batch behind (#366 K1).
        let pending = &self.pending;
        // Collected, not a lazy iterator: an iterator adapter's closure held
        // across the `transact` await makes the future's type depend on a
        // closure over borrowed lifetimes, which the Python binding's
        // `future_into_py` rejects ("FnOnce is not general enough").
        let widened: Vec<(&str, &str)> = by_entity
            .iter()
            .flat_map(|(entity, props)| {
                props
                    .iter()
                    .map(move |(name, _)| (entity.as_str(), name.as_str()))
            })
            .collect();
        let indexes_to_build = manager
            .transact(
                |draft| build_draft(draft, pending, &new_nullability),
                |changes| async move { changes.ensure_widened(widened) },
            )
            .await
            .map_err(schema_error)?;

        // The catalog holds the declaration: commits from here re-validate
        // against it. Released before the backfill, whose flush barrier takes
        // the same lock.
        drop(declaration_lock);

        // Copy each new label's flushed rows into its table, now that the
        // label and all of this batch's properties for it are in the catalog
        // (the table is created with their columns), and before the index
        // builds below, so those cover the copied rows.
        //
        // Test-only seam (no-op without `fail/failpoints`): the new labels are
        // in the live catalog, which any commit may now save, and not yet
        // backfilled.
        if !new_labels.is_empty() {
            fail::fail_point!("schema_builder::label-declared-before-backfill");
        }
        for label in &new_labels {
            self.db
                .inner
                .backfill_declared_label(label)
                .await
                .map_err(UniError::Internal)?;
        }

        // Test-only seam (no-op without `fail/failpoints`): the batch is
        // saved and live, its backfill done, its markers not yet cleared.
        fail::fail_point!("schema_builder::declared-before-save");

        for label in &new_labels {
            self.db
                .inner
                .storage
                .clear_label_backfill_marker(label)
                .await
                .map_err(UniError::Internal)?;
        }

        self.db.build_declared_indexes(&indexes_to_build).await
    }

    /// Checks the names of the properties, and takes away what a label or an
    /// edge type that was dropped, and that this batch declares again, left.
    async fn forget_dropped(&self) -> Result<()> {
        // Before anything changes: a name refused part-way would leave the
        // properties of a dropped label gone although `apply` failed.
        for change in &self.pending {
            if let SchemaChange::AddProperty { name, .. } = change {
                uni_common::core::schema::validate_property_name(name).map_err(|e| {
                    UniError::Schema {
                        message: e.to_string(),
                    }
                })?;
            }
        }
        for change in &self.pending {
            let target = match change {
                SchemaChange::AddLabel { name, .. } => ConstraintTarget::Label(name.clone()),
                SchemaChange::AddEdgeType { name, .. } => ConstraintTarget::EdgeType(name.clone()),
                _ => continue,
            };
            let mut properties = Vec::new();
            for change in &self.pending {
                if let SchemaChange::AddProperty {
                    label_or_type,
                    name,
                    data_type,
                    nullable,
                    ..
                } = change
                    && label_or_type == target.name()
                {
                    properties.push(RedeclaredProperty {
                        name: name.clone(),
                        data_type: data_type.clone(),
                        nullable: *nullable,
                    });
                }
            }
            self.db.forget_dropped(&target, &properties).await?;
        }
        Ok(())
    }
}

/// A DDL error as a `UniError`: a typed error keeps its variant, anything
/// else is a schema error.
fn schema_error(e: anyhow::Error) -> UniError {
    match e.downcast::<UniError>() {
        Ok(uni) => uni,
        Err(e) => UniError::Schema {
            message: e.to_string(),
        },
    }
}

/// Applies `pending` to `draft`, for [`SchemaBuilder::apply`]: in order, but
/// the indexes after the labels and properties they are on, wherever in the
/// batch they were staged.
///
/// `new_nullability[i]` is the nullability decided for `pending[i]` when it
/// adds a property the live catalog lacked. Returns the `(label, index name)`
/// of each index the batch adds, to be built once the draft is live.
fn build_draft(
    draft: &mut uni_common::core::schema::SchemaDraft<'_>,
    pending: &[SchemaChange],
    new_nullability: &[Option<bool>],
) -> anyhow::Result<Vec<(String, String)>> {
    let schema_err = |e: anyhow::Error| -> anyhow::Error {
        UniError::Schema {
            message: e.to_string(),
        }
        .into()
    };
    let mut indexes_to_build = Vec::new();
    let is_index = |change: &SchemaChange| matches!(change, SchemaChange::AddIndex(_));
    let declarations = pending.iter().zip(new_nullability);
    let indexes = declarations.clone().filter(|(change, _)| is_index(change));
    let elements = declarations.filter(|(change, _)| !is_index(change));
    for (change, decided) in elements.chain(indexes) {
        match change {
            // After every other change: see below.
            SchemaChange::AddUniqueConstraint { .. } => {}
            SchemaChange::AddLabel { name, description } => {
                match draft.add_label_with_desc(name, description.clone()) {
                    Ok(_) => {}
                    // A re-declaration: a description it gives replaces the
                    // stored one (it used to be dropped); none keeps it.
                    Err(e) if e.to_string().contains("already exists") => {
                        let stored = draft
                            .schema()
                            .resolve_label(name)
                            .and_then(|m| m.description.clone());
                        if description.is_some() && *description != stored {
                            draft
                                .set_label_description(name, description.clone())
                                .map_err(schema_err)?;
                        }
                    }
                    Err(e) => return Err(schema_err(e)),
                }
            }
            SchemaChange::AddProperty {
                label_or_type,
                name,
                data_type,
                nullable,
                description,
            } => {
                // `declare_property` is idempotent for an identical re-declaration
                // (the register-on-every-open pattern) but errors on a type or
                // nullability conflict. The old `add_property_with_desc` +
                // swallow-"already exists" combination silently ignored dim
                // changes like VECTOR(4) → VECTOR(8) (issue #137).
                // A `NOT NULL` property cannot be satisfied by rows that
                // already exist -- they have no value for it. `property()`
                // defaults to NOT NULL, so rejecting would make the most
                // common builder call fail against any populated label.
                // Store it nullable instead (the column then matches what
                // the data can actually support) and record the declaration
                // as required on write, so NOT NULL is enforced on every
                // write after it.
                //
                // That adjustment applies only to a property being added.
                // Applying it to one already in the catalog was issue #286:
                // a label declared while empty recorded NOT NULL, and every
                // later re-declaration of the same unchanged schema was
                // rewritten to nullable and then collided with the recorded
                // value, so a store could not be reopened once it held rows.
                // `declare_property` decides idempotency by comparing the
                // declaration against the stored one, so anything that
                // rewrites the declaration first defeats that check.
                let existing = draft
                    .schema()
                    .properties
                    .get(label_or_type)
                    .and_then(|props| props.get(name))
                    .map(|meta| (meta.nullable, meta.required_for_writes));
                // Recorded NOT NULL (over rows that existed when it was
                // declared), now re-declared nullable: a change of
                // declaration, refused as `declare_property` refuses
                // NOT NULL -> nullable on a stored NOT NULL column.
                if let Some((_, true)) = existing
                    && *nullable
                {
                    return Err(schema_err(anyhow::anyhow!(
                        "Property '{name}' on '{label_or_type}' is declared NOT NULL (rows \
                         that existed when it was declared may lack it); cannot re-declare it \
                         as nullable. Declare it NOT NULL (`property`), or use a new property \
                         name"
                    )));
                }
                let effective_nullable = match existing.map(|(stored, _)| stored) {
                    // Stored nullable, now (re-)declared NOT NULL: the
                    // adjustment below, applied on an earlier open, or a
                    // property declared nullable before. Keep the stored
                    // value so re-registering the same schema stays a no-op;
                    // the declaration is recorded as required on write below.
                    Some(true) if !nullable => true,
                    // Otherwise pass the declaration through untouched and
                    // let `declare_property` judge it — identical is a
                    // no-op, a genuine change still errors (issue #137).
                    Some(_) => *nullable,
                    // New property: relax NOT NULL only if rows exist that
                    // cannot satisfy it, as decided before the draft.
                    None => decided.unwrap_or(*nullable),
                };
                let added = draft
                    .declare_property(
                        label_or_type,
                        name,
                        data_type.clone(),
                        effective_nullable,
                        description.clone(),
                    )
                    .map_err(schema_err)?;
                // Declared NOT NULL over a nullable column: enforced on every
                // later write, while the rows stored without it keep `null`.
                draft
                    .set_required_for_writes(label_or_type, name, !nullable && effective_nullable)
                    .map_err(schema_err)?;
                // An identical re-declaration with a new description updates
                // it, as for labels and edge types.
                if !added && description.is_some() {
                    let stored = draft
                        .schema()
                        .properties
                        .get(label_or_type)
                        .and_then(|props| props.get(name))
                        .and_then(|meta| meta.description.clone());
                    if *description != stored {
                        draft
                            .set_property_description(label_or_type, name, description.clone())
                            .map_err(schema_err)?;
                    }
                }
            }
            SchemaChange::AddIndex(idx) => {
                // The Python config paths build an `IndexDefinition` with no
                // schema in scope, so a vector index can still carry the
                // `AUTO_SUB_VECTORS` sentinel here. Resolve it (and attach a
                // refine default) against the declared column type before it
                // is registered, so a persisted schema never holds the
                // sentinel regardless of which surface created the index.
                let declared = idx;
                let mut idx = match declared.clone() {
                    uni_common::core::schema::IndexDefinition::Vector(mut cfg) => {
                        let dim = uni_store::storage::index_manager::index_build_dim(
                            draft.schema(),
                            &cfg,
                        );
                        uni_store::storage::index_manager::resolve_vector_index_defaults(
                            &mut cfg, dim, None,
                        );
                        // A MUVERA inner count chosen without the width of the
                        // derived column may not divide it.
                        uni_store::storage::index_manager::resolve_declared_vector_index(
                            draft.schema(),
                            &mut cfg,
                        );
                        uni_common::core::schema::IndexDefinition::Vector(cfg)
                    }
                    // The key a scalar index is stored with, so that the
                    // comparison below sees the same configuration. A
                    // refusal is reported by `add_index`.
                    uni_common::core::schema::IndexDefinition::Scalar(mut cfg) => {
                        let _ = draft.schema().resolve_scalar_index(&mut cfg);
                        uni_common::core::schema::IndexDefinition::Scalar(cfg)
                    }
                    other => other,
                };
                // Skip the synchronous Lance rebuild when the index is
                // already registered with the same config — re-applying
                // the same schema is the documented "register on every
                // KB-open" pattern, and rebuilding all indexes per
                // re-apply is what made KB-open take minutes (issue
                // rustic-ai/uni-db#63).
                //
                // Compare configuration only. `IndexDefinition`'s derived
                // `PartialEq` includes lifecycle `metadata`, which only the
                // storage layer sets after a build, while a declaration
                // always carries the default. Comparing with `==` therefore
                // reported "different" for every index that had actually
                // been built, so this guard stopped working the moment it
                // mattered and #63's rebuild-per-open came back.
                //
                // When the config matches, leave the stored definition
                // alone: `add_index` is upsert-by-name and would replace it
                // with this metadata-less declaration, discarding the
                // build status and timestamp that the index-lifecycle
                // reporting reads.
                let already_present = draft
                    .get_index(idx.name())
                    .is_some_and(|existing| existing.same_config_as(&idx));
                if !already_present {
                    // What the build would refuse from the schema alone is
                    // refused here, before the batch is published. As declared:
                    // resolving replaced a sub-vector count that does not fit.
                    uni_store::storage::index_manager::check_index_declaration(
                        draft.schema(),
                        declared,
                    )
                    .map_err(schema_err)?;
                    let added = (idx.label().to_string(), idx.name().to_string());
                    uni_store::storage::index_manager::mark_unbuilt(&mut idx);
                    draft.add_index(idx).map_err(schema_err)?;
                    indexes_to_build.push(added);
                }
            }
            SchemaChange::AddEdgeType {
                name,
                from_labels,
                to_labels,
                description,
            } => {
                match draft.add_edge_type_with_desc(
                    name,
                    from_labels.clone(),
                    to_labels.clone(),
                    description.clone(),
                ) {
                    Ok(_) => {}
                    Err(e) if e.to_string().contains("already exists") => {
                        // `add_edge_type_with_desc` errors on NAME collision
                        // and returns BEFORE updating the stored labels. A
                        // re-declaration is idempotent only when the existing
                        // endpoint labels match; a re-declaration with
                        // different from/to labels is a real conflict that
                        // must not be silently swallowed (which would leave
                        // the stale definition). Mirror `declare_property`
                        // and surface it.
                        let matches = draft.schema().resolve_edge_type(name).is_some_and(|m| {
                            &m.src_labels == from_labels && &m.dst_labels == to_labels
                        });
                        if !matches {
                            return Err(UniError::Schema {
                                message: format!(
                                    "edge type '{name}' already exists with different \
                                     endpoint labels; drop it before re-declaring with \
                                     from={from_labels:?} to={to_labels:?}"
                                ),
                            }
                            .into());
                        }
                        // A description the re-declaration gives replaces the
                        // stored one, as for labels.
                        let stored = draft
                            .schema()
                            .resolve_edge_type(name)
                            .and_then(|m| m.description.clone());
                        if description.is_some() && *description != stored {
                            draft
                                .set_edge_type_description(name, description.clone())
                                .map_err(schema_err)?;
                        }
                    }
                    Err(e) => return Err(schema_err(e)),
                }
            }
        }
    }
    // Constraints last, so a constraint may name a label, an edge type or a
    // property this batch declares, wherever in the batch it was staged.
    for change in pending {
        if let SchemaChange::AddUniqueConstraint { target, properties } = change {
            let decision = draft.schema().name_new_constraint(
                None,
                target.clone(),
                ConstraintType::Unique {
                    properties: properties.clone(),
                },
                true,
            )?;
            if let ConstraintDeclaration::Add(constraint) = decision {
                draft.add_constraint(constraint).map_err(schema_err)?;
            }
        }
    }
    Ok(indexes_to_build)
}

#[must_use = "builders do nothing until .done() or .apply() is called"]
pub struct LabelBuilder<'a> {
    builder: SchemaBuilder<'a>,
    name: String,
    description: Option<String>,
}

impl<'a> LabelBuilder<'a> {
    fn new(builder: SchemaBuilder<'a>, name: String) -> Self {
        Self {
            builder,
            name,
            description: None,
        }
    }

    pub fn description(mut self, desc: &str) -> Self {
        self.description = Some(desc.to_string());
        self
    }

    pub fn property(mut self, name: &str, data_type: DataType) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            false,
            None,
        );
        self
    }

    pub fn property_nullable(mut self, name: &str, data_type: DataType) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            true,
            None,
        );
        self
    }

    pub fn property_described(mut self, name: &str, data_type: DataType, desc: &str) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            false,
            Some(desc.to_string()),
        );
        self
    }

    pub fn vector(self, name: &str, dimensions: usize) -> Self {
        self.property(name, DataType::Vector { dimensions })
    }

    /// Declare a UNIQUE constraint over `properties` of this label.
    ///
    /// No two vertices of the label may hold the same values for all of
    /// `properties` (a vertex missing one of them is not checked). The
    /// constraint is named `{label}_{properties}_unique` and recorded in the
    /// same catalog change as the rest of the batch; the properties must be
    /// declared, in this batch or before. Applying it again is a no-op.
    ///
    /// # Errors
    ///
    /// `apply` fails with `UniError::Constraint`, recording nothing, when
    /// vertices of the label already break the constraint, and with
    /// `UniError::Schema` when a property is not declared.
    pub fn unique(mut self, properties: &[&str]) -> Self {
        self.builder
            .pending
            .push(SchemaChange::AddUniqueConstraint {
                target: ConstraintTarget::Label(self.name.clone()),
                properties: properties.iter().map(|p| (*p).to_string()).collect(),
            });
        self
    }

    pub fn index(mut self, property: &str, index_type: IndexType) -> Self {
        let idx = match index_type {
            IndexType::Vector(cfg) => IndexDefinition::Vector(VectorIndexConfig {
                name: format!("idx_{}_{}", self.name, property),
                label: self.name.clone(),
                property: property.to_string(),
                index_type: cfg.algorithm.into_internal(),
                metric: cfg.metric.into_internal(),
                embedding_config: cfg.embedding.map(|e| e.into_internal()),
                // The typed `VectorAlgo` takes an explicit `sub_vectors`, so
                // there is no sentinel to resolve here; the refine default is
                // still filled in on apply.
                default_refine_factor: None,
                metadata: Default::default(),
            }),
            IndexType::FullText => IndexDefinition::FullText(FullTextIndexConfig {
                name: format!("fts_{}_{}", self.name, property),
                label: self.name.clone(),
                properties: vec![property.to_string()],
                tokenizer: TokenizerConfig::Standard,
                with_positions: true,
                metadata: Default::default(),
            }),
            IndexType::FullTextWithAnalyzer(analyzer) => {
                IndexDefinition::FullText(FullTextIndexConfig {
                    name: format!("fts_{}_{}", self.name, property),
                    label: self.name.clone(),
                    properties: vec![property.to_string()],
                    tokenizer: TokenizerConfig::Analyzer(analyzer),
                    with_positions: true,
                    metadata: Default::default(),
                })
            }
            IndexType::Scalar(stype) => IndexDefinition::Scalar(ScalarIndexConfig {
                name: format!("idx_{}_{}", self.name, property),
                label: self.name.clone(),
                properties: vec![property.to_string()],
                index_type: stype.into_internal(),
                where_clause: None,
                metadata: Default::default(),
                key: None,
            }),
            IndexType::Inverted(config) => IndexDefinition::Inverted(config),
            IndexType::Sparse {
                dimensions,
                quantize,
                embedding,
                idf,
            } => IndexDefinition::Sparse(uni_common::core::schema::SparseVectorIndexConfig {
                name: format!("idx_{}_{}", self.name, property),
                label: self.name.clone(),
                property: property.to_string(),
                dimensions,
                quantize,
                idf_modifier: idf,
                embedding_config: embedding.map(EmbeddingCfg::into_internal),
                metadata: Default::default(),
            }),
        };
        self.builder.pending.push(SchemaChange::AddIndex(idx));
        self
    }

    pub fn done(mut self) -> SchemaBuilder<'a> {
        self.builder.pending.insert(
            0,
            SchemaChange::AddLabel {
                name: self.name,
                description: self.description,
            },
        );
        self.builder
    }

    // Chaining
    pub fn label(self, name: &str) -> LabelBuilder<'a> {
        self.done().label(name)
    }

    pub fn edge_type(self, name: &str, from: &[&str], to: &[&str]) -> EdgeTypeBuilder<'a> {
        self.done().edge_type(name, from, to)
    }

    pub async fn apply(self) -> Result<()> {
        self.done().apply().await
    }
}

#[must_use = "builders do nothing until .done() or .apply() is called"]
pub struct EdgeTypeBuilder<'a> {
    builder: SchemaBuilder<'a>,
    name: String,
    from_labels: Vec<String>,
    to_labels: Vec<String>,
    description: Option<String>,
}

impl<'a> EdgeTypeBuilder<'a> {
    fn new(
        builder: SchemaBuilder<'a>,
        name: String,
        from_labels: Vec<String>,
        to_labels: Vec<String>,
    ) -> Self {
        Self {
            builder,
            name,
            from_labels,
            to_labels,
            description: None,
        }
    }

    pub fn description(mut self, desc: &str) -> Self {
        self.description = Some(desc.to_string());
        self
    }

    /// Declares a `NOT NULL` property of the edge type.
    ///
    /// Every relationship of the type must carry a non-null value for it, on
    /// every write path, as for a label's `NOT NULL` property; a write that
    /// leaves it missing or null fails with `UniError::Constraint`. Declared on
    /// an edge type that already holds relationships, it is recorded nullable
    /// (with a warning), since those have no value. Use
    /// [`Self::property_nullable`] for an optional property.
    pub fn property(mut self, name: &str, data_type: DataType) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            false,
            None,
        );
        self
    }

    /// Declares an optional (nullable) property of the edge type.
    pub fn property_nullable(mut self, name: &str, data_type: DataType) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            true,
            None,
        );
        self
    }

    pub fn property_described(mut self, name: &str, data_type: DataType, desc: &str) -> Self {
        push_add_property(
            &mut self.builder.pending,
            &self.name,
            name,
            data_type,
            false,
            Some(desc.to_string()),
        );
        self
    }

    /// Declare a UNIQUE constraint over `properties` of this edge type.
    ///
    /// No two edges of the type may hold the same values for all of
    /// `properties` (an edge missing one of them is not checked). The
    /// constraint is named `{edge_type}_{properties}_unique` and recorded in
    /// the same catalog change as the rest of the batch; the properties must
    /// be declared, in this batch or before. Applying it again is a no-op.
    ///
    /// # Errors
    ///
    /// `apply` fails with `UniError::Constraint`, recording nothing, when
    /// edges of the type already break the constraint, and with
    /// `UniError::Schema` when a property is not declared.
    pub fn unique(mut self, properties: &[&str]) -> Self {
        self.builder
            .pending
            .push(SchemaChange::AddUniqueConstraint {
                target: ConstraintTarget::EdgeType(self.name.clone()),
                properties: properties.iter().map(|p| (*p).to_string()).collect(),
            });
        self
    }

    pub fn done(mut self) -> SchemaBuilder<'a> {
        self.builder.pending.insert(
            0,
            SchemaChange::AddEdgeType {
                name: self.name,
                from_labels: self.from_labels,
                to_labels: self.to_labels,
                description: self.description,
            },
        );
        self.builder
    }

    pub fn label(self, name: &str) -> LabelBuilder<'a> {
        self.done().label(name)
    }

    pub fn edge_type(self, name: &str, from: &[&str], to: &[&str]) -> EdgeTypeBuilder<'a> {
        self.done().edge_type(name, from, to)
    }

    pub async fn apply(self) -> Result<()> {
        self.done().apply().await
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LabelInfo {
    pub name: String,
    pub count: usize,
    pub properties: Vec<PropertyInfo>,
    pub indexes: Vec<IndexInfo>,
    pub constraints: Vec<ConstraintInfo>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EdgeTypeInfo {
    pub name: String,
    pub count: usize,
    pub source_labels: Vec<String>,
    pub target_labels: Vec<String>,
    pub properties: Vec<PropertyInfo>,
    pub indexes: Vec<IndexInfo>,
    pub constraints: Vec<ConstraintInfo>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PropertyInfo {
    pub name: String,
    pub data_type: String,
    /// Whether a write may leave the property null: `false` for a property
    /// declared `NOT NULL`, including one declared over rows that already
    /// existed (those rows read null; every later write must supply it).
    pub nullable: bool,
    pub is_indexed: bool,
    pub description: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IndexInfo {
    pub name: String,
    pub index_type: String,
    pub properties: Vec<String>,
    pub status: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ConstraintInfo {
    pub name: String,
    pub constraint_type: String,
    pub properties: Vec<String>,
    pub enabled: bool,
}

#[non_exhaustive]
pub enum IndexType {
    Vector(VectorIndexCfg),
    /// Full-text index using the default (standard) analyzer.
    FullText,
    /// Full-text index with an explicit analyzer pipeline (tokenizer, language,
    /// stemming, stop words, ...). Construct via [`IndexType::full_text_with_analyzer`].
    FullTextWithAnalyzer(AnalyzerConfig),
    Scalar(ScalarType),
    Inverted(uni_common::core::schema::InvertedIndexConfig),
    /// Scored sparse-vector (SPLADE / learned-sparse) index. `dimensions` is the
    /// term-space cardinality of the column; `quantize` stores 8-bit per-term
    /// quantized weights (≈ lossless, ~4× smaller; default on); `embedding`
    /// auto-embeds a text column into the sparse column via a xervo sparse model;
    /// `idf` reweights query terms by inverse document frequency at query time
    /// (off by default — see `SparseVectorIndexConfig::idf_modifier`).
    Sparse {
        dimensions: usize,
        quantize: bool,
        embedding: Option<EmbeddingCfg>,
        idf: bool,
    },
}

impl IndexType {
    /// A full-text index with an explicit analyzer pipeline.
    ///
    /// Use this to configure the base tokenizer, language, stemming, stop-word
    /// removal, ASCII folding and token-length limits. Plain
    /// [`IndexType::FullText`] keeps the default (standard) analyzer.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use uni_common::core::schema::{AnalyzerConfig, FtsLanguage};
    /// let idx = IndexType::full_text_with_analyzer(AnalyzerConfig {
    ///     language: FtsLanguage::French,
    ///     ..AnalyzerConfig::default()
    /// });
    /// ```
    #[must_use]
    pub fn full_text_with_analyzer(analyzer: AnalyzerConfig) -> Self {
        Self::FullTextWithAnalyzer(analyzer)
    }

    /// A sparse-vector index over a `dimensions`-wide term space with 8-bit
    /// weight quantization enabled (the default; use the [`IndexType::Sparse`]
    /// struct variant directly to disable it or to set auto-embedding).
    #[must_use]
    pub fn sparse(dimensions: usize) -> Self {
        Self::Sparse {
            dimensions,
            quantize: true,
            embedding: None,
            idf: false,
        }
    }

    /// A sparse-vector index that auto-embeds a text column into the sparse
    /// column via the given xervo sparse model (quantization on).
    #[must_use]
    pub fn sparse_with_embedding(dimensions: usize, embedding: EmbeddingCfg) -> Self {
        Self::Sparse {
            dimensions,
            quantize: true,
            embedding: Some(embedding),
            idf: false,
        }
    }
}

pub struct VectorIndexCfg {
    pub algorithm: VectorAlgo,
    pub metric: VectorMetric,
    pub embedding: Option<EmbeddingCfg>,
}

/// Embedding configuration for auto-embedding during index writes.
pub struct EmbeddingCfg {
    /// Model alias from the Uni-Xervo catalog (for example: "embed/default").
    pub alias: String,
    pub source_properties: Vec<String>,
    pub batch_size: usize,
    /// Prefix prepended to text before embedding during auto-embed (document side).
    /// Example: `"search_document: "` for Nomic models. Include any trailing space.
    pub document_prefix: Option<String>,
    /// Prefix prepended to text before embedding during query-time embed calls.
    /// Example: `"search_query: "` for Nomic models. Include any trailing space.
    pub query_prefix: Option<String>,
}

impl EmbeddingCfg {
    fn into_internal(self) -> EmbeddingConfig {
        EmbeddingConfig {
            alias: self.alias,
            source_properties: self.source_properties,
            batch_size: self.batch_size,
            document_prefix: self.document_prefix,
            query_prefix: self.query_prefix,
        }
    }
}

#[non_exhaustive]
pub enum VectorAlgo {
    Flat,
    IvfFlat {
        partitions: u32,
    },
    IvfPq {
        partitions: u32,
        sub_vectors: u32,
    },
    IvfSq {
        partitions: u32,
    },
    IvfRq {
        partitions: u32,
        num_bits: Option<u8>,
    },
    Hnsw {
        m: u32,
        ef_construction: u32,
        partitions: Option<u32>,
    },
    HnswFlat {
        m: u32,
        ef_construction: u32,
        partitions: Option<u32>,
    },
    HnswSq {
        m: u32,
        ef_construction: u32,
        partitions: Option<u32>,
    },
    HnswPq {
        m: u32,
        ef_construction: u32,
        sub_vectors: u32,
        partitions: Option<u32>,
    },
    /// MUVERA (ColBERT/MaxSim) Fixed-Dimensional Encoding: the source multi-vector is
    /// encoded into a derived single-vector column indexed by `inner`. Use
    /// [`crate::api::schema::DEFAULT_FDE_SEED`] for `seed` unless reproducing a specific
    /// transform. See `uni_common::muvera`.
    Muvera {
        k_sim: u32,
        reps: u32,
        d_proj: u32,
        seed: u64,
        inner: Box<VectorAlgo>,
    },
}

/// Default MUVERA FDE seed for [`VectorAlgo::Muvera`] (re-exported for ergonomics).
pub use uni_common::muvera::DEFAULT_FDE_SEED;

impl VectorAlgo {
    fn into_internal(self) -> VectorIndexType {
        match self {
            VectorAlgo::Flat => VectorIndexType::Flat,
            VectorAlgo::IvfFlat { partitions } => VectorIndexType::IvfFlat {
                num_partitions: partitions,
            },
            VectorAlgo::IvfPq {
                partitions,
                sub_vectors,
            } => VectorIndexType::IvfPq {
                num_partitions: partitions,
                num_sub_vectors: sub_vectors,
                bits_per_subvector: 8,
            },
            VectorAlgo::IvfSq { partitions } => VectorIndexType::IvfSq {
                num_partitions: partitions,
            },
            VectorAlgo::IvfRq {
                partitions,
                num_bits,
            } => VectorIndexType::IvfRq {
                num_partitions: partitions,
                num_bits,
            },
            VectorAlgo::HnswFlat {
                m,
                ef_construction,
                partitions,
            } => VectorIndexType::HnswFlat {
                m,
                ef_construction,
                num_partitions: partitions,
            },
            VectorAlgo::Hnsw {
                m,
                ef_construction,
                partitions,
            }
            | VectorAlgo::HnswSq {
                m,
                ef_construction,
                partitions,
            } => VectorIndexType::HnswSq {
                m,
                ef_construction,
                num_partitions: partitions,
            },
            VectorAlgo::HnswPq {
                m,
                ef_construction,
                sub_vectors,
                partitions,
            } => VectorIndexType::HnswPq {
                m,
                ef_construction,
                num_sub_vectors: sub_vectors,
                num_partitions: partitions,
            },
            VectorAlgo::Muvera {
                k_sim,
                reps,
                d_proj,
                seed,
                inner,
            } => VectorIndexType::Muvera {
                k_sim,
                reps,
                d_proj,
                seed,
                inner: Box::new(inner.into_internal()),
            },
        }
    }
}

#[non_exhaustive]
pub enum VectorMetric {
    Cosine,
    L2,
    Dot,
    /// L1 / Manhattan distance. Searched exact/brute-force — L1 columns cannot
    /// build an ANN vector index.
    L1,
}

impl VectorMetric {
    fn into_internal(self) -> DistanceMetric {
        match self {
            VectorMetric::Cosine => DistanceMetric::Cosine,
            VectorMetric::L2 => DistanceMetric::L2,
            VectorMetric::Dot => DistanceMetric::Dot,
            VectorMetric::L1 => DistanceMetric::L1,
        }
    }
}

#[non_exhaustive]
pub enum ScalarType {
    BTree,
    Hash,
    Bitmap,
    LabelList,
}

impl ScalarType {
    fn into_internal(self) -> ScalarIndexType {
        match self {
            ScalarType::BTree => ScalarIndexType::BTree,
            ScalarType::Hash => ScalarIndexType::Hash,
            ScalarType::Bitmap => ScalarIndexType::Bitmap,
            ScalarType::LabelList => ScalarIndexType::LabelList,
        }
    }
}

// ============================================================================
// Schema introspection
// ============================================================================

/// Whether a schema element (label or edge type) is present and `Active`.
///
/// Shared by `label_exists` / `edge_type_exists`; `state` is the looked-up
/// element's state (`None` when the element is absent from the schema).
fn element_active(state: Option<&uni_common::core::schema::SchemaElementState>) -> bool {
    matches!(
        state,
        Some(uni_common::core::schema::SchemaElementState::Active)
    )
}

/// The `cnt` column of a one-row count query.
///
/// # Errors
///
/// When the query returned no row or no integer: a count that cannot be read
/// is not a count of zero.
fn counted(result: &uni_query::QueryResult) -> Result<usize> {
    let row = result
        .rows()
        .first()
        .ok_or_else(|| UniError::Internal(anyhow::anyhow!("a count query returned no row")))?;
    let count = row.get::<i64>("cnt")?;
    usize::try_from(count).map_err(|e| UniError::Internal(e.into()))
}

/// Build the `PropertyInfo` projection for a label or edge type.
///
/// Shared by [`Uni::get_label_info`] and [`Uni::get_edge_type_info`];
/// `is_indexed` is supplied per element kind because labels consult more
/// index variants (vector / JSON-FTS) than edge types do — keeping the
/// exact per-kind predicate preserves the original behavior.
fn property_infos_for(
    schema: &uni_common::core::schema::Schema,
    name: &str,
    is_indexed: impl Fn(&uni_common::core::schema::IndexDefinition, &str, &str) -> bool,
) -> Vec<crate::api::schema::PropertyInfo> {
    let mut properties = Vec::new();
    if let Some(props) = schema.properties.get(name) {
        // The engine's own columns (`__jfts_`, `__key_`, `__fde_`, `_gen_`)
        // are not properties a user declared or can read back.
        for (prop_name, prop_meta) in props
            .iter()
            .filter(|(n, _)| !uni_common::core::schema::is_reserved_property_name(n))
        {
            properties.push(crate::api::schema::PropertyInfo {
                name: prop_name.clone(),
                // `type_spec`, not `format!("{:?}")`. This field is a type
                // *name* that callers feed back in — the Python binding's
                // `property(name, data_type)` accepts the same dialect — and a
                // Debug rendering produced `"BinaryVector { dimensions: 64 }"`,
                // which nothing accepts.
                data_type: prop_meta.r#type.type_spec(),
                // What writes are held to: false for a property declared NOT
                // NULL, whether or not rows stored before the declaration lack it.
                nullable: !prop_meta.required_on_write(),
                is_indexed: schema
                    .indexes
                    .iter()
                    .any(|idx| is_indexed(idx, name, prop_name)),
                description: prop_meta.description.clone(),
            });
        }
    }
    properties
}

/// Build the `IndexInfo` projection for a label or edge type.
///
/// `descriptor` maps each index targeting `name` to its `(type, props)`
/// pair, returning `None` to skip variants that do not apply to this
/// element kind (e.g. edge types skip vector / JSON-FTS indexes).
fn index_infos_for(
    schema: &uni_common::core::schema::Schema,
    name: &str,
    descriptor: impl Fn(
        &uni_common::core::schema::IndexDefinition,
    ) -> Option<(&'static str, Vec<String>)>,
) -> Vec<crate::api::schema::IndexInfo> {
    let mut indexes = Vec::new();
    for idx in schema.indexes.iter().filter(|i| i.label() == name) {
        let Some((idx_type, idx_props)) = descriptor(idx) else {
            continue;
        };
        indexes.push(crate::api::schema::IndexInfo {
            name: idx.name().to_string(),
            index_type: idx_type.to_string(),
            properties: idx_props,
            status: idx.metadata().status.as_str().to_string(),
        });
    }
    indexes
}

/// Build the `ConstraintInfo` projection for a label or edge type.
///
/// `target_matches` selects the constraints whose target matches `name`
/// (`ConstraintTarget::Label` for labels, `EdgeType` for edge types).
fn constraint_infos_for(
    schema: &uni_common::core::schema::Schema,
    target_matches: impl Fn(&uni_common::core::schema::Constraint) -> bool,
) -> Vec<crate::api::schema::ConstraintInfo> {
    use uni_common::core::schema::ConstraintType;
    let mut constraints = Vec::new();
    for c in &schema.constraints {
        if !target_matches(c) {
            continue;
        }
        let (ctype, cprops) = match &c.constraint_type {
            ConstraintType::Unique { properties } => ("UNIQUE", properties.clone()),
            ConstraintType::Exists { property } => ("EXISTS", vec![property.clone()]),
            ConstraintType::Check { expression } => ("CHECK", vec![expression.clone()]),
            ConstraintType::NodeKey { properties } => ("NODE KEY", properties.clone()),
            _ => ("UNKNOWN", vec![]),
        };
        constraints.push(crate::api::schema::ConstraintInfo {
            name: c.name.clone(),
            constraint_type: ctype.to_string(),
            properties: cprops,
            enabled: c.enabled,
        });
    }
    constraints
}

/// `is_indexed` predicate for label properties (consults vector, scalar,
/// full-text, inverted, and JSON-FTS index variants).
fn label_property_is_indexed(
    idx: &uni_common::core::schema::IndexDefinition,
    name: &str,
    prop_name: &str,
) -> bool {
    use uni_common::core::schema::IndexDefinition;
    match idx {
        IndexDefinition::Vector(v) => v.label == name && v.property.as_str() == prop_name,
        IndexDefinition::Scalar(s) => {
            s.label == name && s.properties.iter().any(|p| p == prop_name)
        }
        IndexDefinition::FullText(f) => {
            f.label == name && f.properties.iter().any(|p| p == prop_name)
        }
        IndexDefinition::Inverted(inv) => inv.label == name && inv.property.as_str() == prop_name,
        IndexDefinition::JsonFullText(j) => j.label == name,
        _ => false,
    }
}

/// `is_indexed` predicate for edge-type properties (scalar, full-text,
/// and inverted only — edges carry no vector / JSON-FTS indexes).
///
/// Every other variant defers to [`label_property_is_indexed`]; a future
/// `IndexDefinition` variant therefore starts applying to edge types too
/// unless it is added to the skip list here.
fn edge_property_is_indexed(
    idx: &uni_common::core::schema::IndexDefinition,
    name: &str,
    prop_name: &str,
) -> bool {
    use uni_common::core::schema::IndexDefinition;
    match idx {
        IndexDefinition::Vector(_) | IndexDefinition::JsonFullText(_) => false,
        other => label_property_is_indexed(other, name, prop_name),
    }
}

/// Index `(type, props)` descriptor for labels (maps all five variants).
fn label_index_descriptor(
    idx: &uni_common::core::schema::IndexDefinition,
) -> Option<(&'static str, Vec<String>)> {
    use uni_common::core::schema::IndexDefinition;
    match idx {
        IndexDefinition::Vector(v) => Some(("VECTOR", vec![v.property.clone()])),
        IndexDefinition::Scalar(s) => Some(("SCALAR", s.properties.clone())),
        IndexDefinition::FullText(f) => Some(("FULLTEXT", f.properties.clone())),
        IndexDefinition::Inverted(inv) => Some(("INVERTED", vec![inv.property.clone()])),
        IndexDefinition::JsonFullText(j) => Some(("JSON_FTS", vec![j.column.clone()])),
        _ => None,
    }
}

/// Index `(type, props)` descriptor for edge types (skips vector /
/// JSON-FTS variants).
///
/// Every other variant defers to [`label_index_descriptor`]; a future
/// `IndexDefinition` variant therefore starts being reported for edge types
/// too unless it is added to the skip list here.
fn edge_index_descriptor(
    idx: &uni_common::core::schema::IndexDefinition,
) -> Option<(&'static str, Vec<String>)> {
    use uni_common::core::schema::IndexDefinition;
    match idx {
        IndexDefinition::Vector(_) | IndexDefinition::JsonFullText(_) => None,
        other => label_index_descriptor(other),
    }
}

/// Reads a user-written schema file, refusing keys the schema format lacks.
///
/// The persisted catalog is decoded leniently, so an older binary can read a
/// newer catalog; a hand-written file is not a catalog, and a misspelled key
/// there (`"nulable"`) would otherwise be dropped. Every key serde skips is
/// collected and the file refused, naming each by its path.
///
/// # Errors
///
/// [`UniError::InvalidArgument`] (arg `schema_file`) when the file cannot be
/// read, is not a schema, or holds a key the format does not have.
pub(crate) async fn read_schema_file(path: &Path) -> Result<uni_common::core::schema::Schema> {
    let invalid = |message: String| UniError::InvalidArgument {
        arg: "schema_file".to_string(),
        message,
    };
    let content = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| invalid(format!("cannot read {}: {e}", path.display())))?;
    let mut ignored: Vec<String> = Vec::new();
    let mut de = serde_json::Deserializer::from_str(&content);
    let schema: uni_common::core::schema::Schema =
        serde_ignored::deserialize(&mut de, |p| ignored.push(p.to_string()))
            .map_err(|e| invalid(format!("{} is not a schema: {e}", path.display())))?;
    de.end()
        .map_err(|e| invalid(format!("{} is not a schema: {e}", path.display())))?;
    if !ignored.is_empty() {
        return Err(invalid(format!(
            "{} holds key(s) the schema format does not have: {}; \
             correct or remove them (the file has the form of catalog/schema.json)",
            path.display(),
            ignored.join(", ")
        )));
    }
    Ok(schema)
}

/// The properties `schema` declares for `name`.
fn redeclared(schema: &uni_common::core::schema::Schema, name: &str) -> Vec<RedeclaredProperty> {
    let declared = schema.properties.get(name).into_iter().flatten();
    declared
        .map(|(property, meta)| RedeclaredProperty {
            name: property.clone(),
            data_type: meta.r#type.clone(),
            nullable: meta.nullable && !meta.required_for_writes,
        })
        .collect()
}

impl Uni {
    pub fn schema(&self) -> SchemaBuilder<'_> {
        SchemaBuilder::new(self)
    }

    /// Declares the schema in the JSON file at `path`.
    ///
    /// The file has the catalog's own form (`catalog/schema.json`). Labels,
    /// edge types, properties and indexes it adds are declared through the
    /// same draft-and-publish path as [`SchemaBuilder::apply`]; properties it
    /// adds to populated entities must fit the values they hold.
    ///
    /// # Errors
    ///
    /// The file cannot be read; it is not a schema (decoded strictly: a key
    /// the schema format does not have is refused with its path, where the
    /// catalog's own reader would drop it); or a declaration is refused.
    pub async fn load_schema(&self, path: impl AsRef<Path>) -> Result<()> {
        let schema = read_schema_file(path.as_ref()).await?;
        names::unjudged(self.apply_loaded_schema(schema)).await
    }

    /// Declares `schema`, as read by [`read_schema_file`].
    pub(crate) async fn apply_loaded_schema(
        &self,
        schema: uni_common::core::schema::Schema,
    ) -> Result<()> {
        // What the file declares again after it was dropped here.
        for name in schema.labels.keys() {
            if schema.declares_label(name) {
                let target = ConstraintTarget::Label(name.clone());
                self.forget_dropped(&target, &redeclared(&schema, name))
                    .await?;
            }
        }
        for name in schema.edge_types.keys() {
            if schema.declares_edge_type(name) {
                let target = ConstraintTarget::EdgeType(name.clone());
                self.forget_dropped(&target, &redeclared(&schema, name))
                    .await?;
            }
        }
        // As in `SchemaBuilder::apply`: no snapshot restore meanwhile.
        let _change = self.inner.storage.store_states().begin_change(None).await?;
        // Indexes the file adds are held to what every declaration is, each
        // against the file's schema with those before it. One the catalog
        // records already is not judged again. Before storage is changed.
        let mut added_indexes: Vec<uni_common::core::schema::IndexDefinition> = {
            let current = self.inner.schema.schema();
            let is_recorded = |index: &uni_common::core::schema::IndexDefinition| {
                current.indexes.iter().any(|recorded| {
                    recorded.name() == index.name()
                        && recorded.label() == index.label()
                        && recorded.properties() == index.properties()
                        && std::mem::discriminant(recorded) == std::mem::discriminant(index)
                })
            };
            let added = schema.indexes.iter().filter(|index| !is_recorded(index));
            added.cloned().collect()
        };
        if !added_indexes.is_empty() {
            let mut without = schema.clone();
            without.indexes.retain(|index| {
                !added_indexes
                    .iter()
                    .any(|added| added.name() == index.name())
            });
            for index in &added_indexes {
                uni_store::storage::index_manager::check_index_declaration(&without, index)
                    .map_err(schema_error)?;
                without.indexes.push(index.clone());
            }
        }

        // Labels the loaded schema adds may already hold schemaless vertices,
        // flushed into the main table only; they are backfilled into the new
        // labels' tables as `SchemaBuilder::apply` does (#304).
        let new_labels: Vec<String> = {
            let current = self.inner.schema.schema();
            schema
                .labels
                .keys()
                .filter(|name| current.resolve_label(name).is_none())
                .cloned()
                .collect()
        };

        // Properties the loaded schema adds to a label or an edge type, old or
        // new. Their existing values must fit the declared types (refused
        // before anything changes, as `SchemaBuilder::apply` does), and
        // storage is widened before the catalog names the columns, under the
        // writer's declaration lock.
        // (entity, its kind, the properties it gains)
        type Gain = (String, DeclaredEntity, Vec<(String, DataType)>);
        let added: Vec<Gain> = {
            let current = self.inner.schema.schema();
            schema
                .properties
                .iter()
                .filter_map(|(entity, props)| {
                    let kind = if schema.resolve_label(entity).is_some() {
                        DeclaredEntity::Label
                    } else if schema.resolve_edge_type(entity).is_some() {
                        DeclaredEntity::EdgeType
                    } else {
                        return None;
                    };
                    let have = current.properties.get(entity);
                    let new: Vec<(String, DataType)> = props
                        .iter()
                        .filter(|(name, _)| !have.is_some_and(|h| h.contains_key(*name)))
                        .map(|(name, meta)| (name.clone(), meta.r#type.clone()))
                        .collect();
                    (!new.is_empty()).then(|| (entity.clone(), kind, new))
                })
                .collect()
        };
        // A new label also gains what an edge type of its name declares.
        let gaining: Vec<&str> = {
            let storage = &self.inner.storage;
            let inherits = |label: &&String| !storage.inherited_by_new_label(label).is_empty();
            let inheriting = new_labels.iter().filter(inherits);
            let entities = added.iter().map(|(entity, _, _)| entity);
            entities.chain(inheriting).map(String::as_str).collect()
        };
        let mut declaration_lock = match self.inner.writer.as_ref() {
            Some(writer) if !gaining.is_empty() => {
                let held = writer
                    .declaration_lock()
                    .await
                    .map_err(crate::api::storage_error)?;
                writer
                    .flush_before_declaration(&held, &gaining)
                    .await
                    .map_err(crate::api::storage_error)?;
                Some(held)
            }
            _ => None,
        };
        for (entity, kind, properties) in &added {
            self.inner
                .storage
                .check_declared_values(entity, *kind, properties)
                .await
                .map_err(crate::api::storage_error)?;
        }
        for (entity, kind, properties) in &added {
            self.inner
                .storage
                .widen_for_checked_properties(entity, *kind, properties)
                .await
                .map_err(UniError::Internal)?;
        }

        // A NOT NULL property the file adds to a label or an edge type that
        // already holds rows is stored nullable and recorded required on
        // write, as every other declaration surface records it; one the
        // catalog already stores nullable stays nullable (and is recorded
        // required on write), so loading a saved schema again is a no-op (as
        // for `SchemaBuilder::apply`). A file saved from such a catalog
        // carries the flag itself.
        let mut schema = schema;
        // A file says of an index how it is declared. That it was built is true
        // of the store the file was saved from.
        for index in &mut schema.indexes {
            if let Some(added) = added_indexes.iter_mut().find(|a| a.name() == index.name()) {
                *index.metadata_mut() = Default::default();
                uni_store::storage::index_manager::mark_unbuilt(index);
                *added = index.clone();
            }
        }
        {
            let l0 = self
                .inner
                .writer
                .as_ref()
                .map(|w| w.committed_l0_context())
                .unwrap_or_default();
            let current = self.inner.schema.schema();
            for (entity, props) in schema.properties.iter_mut() {
                let stored = current.properties.get(entity);
                let gains = added.iter().any(|(e, _, _)| e == entity);
                for (name, meta) in props.iter_mut() {
                    if meta.nullable {
                        continue;
                    }
                    let stored_nullable = match stored.and_then(|p| p.get(name)) {
                        Some(recorded) => recorded.nullable,
                        None if gains => self
                            .inner
                            .storage
                            .new_property_nullability(entity, name, false, &l0)
                            .await
                            .map_err(UniError::Internal)?,
                        None => false,
                    };
                    // Declared NOT NULL: a nullable column keeps the
                    // declaration as required on write.
                    meta.nullable = stored_nullable;
                    meta.required_for_writes = stored_nullable;
                }
            }
        }

        // Constraints the file adds must be ones the catalog can record
        // (`Schema::name_new_constraint`, judged against the loaded schema
        // without them), and must hold for the rows their targets already
        // hold, before anything is recorded or marked.
        let added_constraints = self.inner.schema.schema().constraints_added_in(&schema);
        if !added_constraints.is_empty() {
            let mut without = schema.clone();
            without
                .constraints
                .retain(|c| !added_constraints.iter().any(|a| a.name == c.name));
            for constraint in &added_constraints {
                let decision = without
                    .name_new_constraint(
                        Some(&constraint.name),
                        constraint.target.clone(),
                        constraint.constraint_type.clone(),
                        false,
                    )
                    .map_err(schema_error)?;
                if let ConstraintDeclaration::Add(c) = decision {
                    without.constraints.push(c);
                }
            }
            self.inner
                .background_executor()
                .prepare_constraint_declaration(&mut declaration_lock, &added_constraints)
                .await
                .map_err(crate::api::storage_error)?;
        }

        for label in &new_labels {
            self.inner
                .storage
                .mark_label_backfill_pending(label)
                .await
                .map_err(crate::api::storage_error)?;
        }

        // As in `SchemaBuilder::apply`.
        self.inner
            .storage
            .index_manager()
            .clear_leftovers(&added_indexes)
            .await
            .map_err(crate::api::storage_error)?;

        // Published through a draft: saved before it goes live, so a failed
        // save leaves the catalog as it was rather than a loaded schema that
        // only a later commit's `save_if_dirty` might persist.
        // Collected for the reason given in `SchemaBuilder::apply`.
        let widened: Vec<(&str, &str)> = added
            .iter()
            .flat_map(|(entity, _, props)| {
                props
                    .iter()
                    .map(move |(name, _)| (entity.as_str(), name.as_str()))
            })
            .collect();
        let loaded = &schema;
        self.inner
            .schema
            .transact(
                |draft| draft.replace(schema.clone()),
                |mut changes| async move {
                    // A property of an entity the file declares neither as a
                    // label nor as an edge type has no table to widen, as
                    // `added` above reflects.
                    changes.added_properties.retain(|(entity, _, _)| {
                        loaded.resolve_label(entity).is_some()
                            || loaded.resolve_edge_type(entity).is_some()
                    });
                    changes.ensure_widened(widened)
                },
            )
            .await
            .map_err(crate::api::storage_error)?;
        // Commits from here re-validate against the loaded schema.
        drop(declaration_lock);

        for label in &new_labels {
            self.inner
                .backfill_declared_label(label)
                .await
                .map_err(UniError::Internal)?;
            self.inner
                .storage
                .clear_label_backfill_marker(label)
                .await
                .map_err(UniError::Internal)?;
        }
        let indexes_to_build: Vec<(String, String)> = added_indexes
            .iter()
            .map(|index| (index.label().to_string(), index.name().to_string()))
            .collect();
        self.build_declared_indexes(&indexes_to_build).await
    }

    /// Takes away what `target`, if it was dropped, left behind, before it is
    /// declared again with `properties`; see `Writer::forget_dropped`.
    async fn forget_dropped(
        &self,
        target: &ConstraintTarget,
        properties: &[RedeclaredProperty],
    ) -> Result<()> {
        // Without a writer the declaration itself is refused.
        let Some(writer) = self.inner.writer.as_ref() else {
            return Ok(());
        };
        writer
            .forget_dropped(target, properties, &RunningStatement::default())
            .await
            .map_err(crate::api::storage_error)
    }

    /// Builds `declared`, the `(label, name)` of indexes the catalog has just
    /// taken in, with the others of their labels.
    ///
    /// Each that could not be built is recorded as not built (not the `ONLINE`
    /// of the declaration), and every label is done before the first error is
    /// returned.
    async fn build_declared_indexes(&self, declared: &[(String, String)]) -> Result<()> {
        let mut labels: Vec<&str> = declared.iter().map(|(l, _)| l.as_str()).collect();
        labels.sort_unstable();
        labels.dedup();
        let mut first_error = None;
        for label in labels {
            for failure in self.indexes().rebuild_now(label).await? {
                let index = failure.index.as_deref();
                if let Some(index) = index {
                    let declared_here =
                        declared.iter().any(|(l, name)| l == label && name == index);
                    if !declared_here {
                        // An index declared before this batch, rebuilt with the
                        // label. Its status says so; this declaration did not
                        // fail.
                        tracing::warn!(
                            label,
                            index,
                            error = %failure.error,
                            "an index declared earlier could not be rebuilt"
                        );
                        continue;
                    }
                    // The build has recorded one the storage engine refused.
                    if !failure.refused {
                        self.inner
                            .storage
                            .index_manager()
                            .record_failed_builds(&[index], &failure.error)
                            .await;
                    }
                }
                first_error.get_or_insert(failure.error);
            }
        }
        match first_error {
            Some(e) => Err(UniError::Internal(e)),
            None => Ok(()),
        }
    }

    pub async fn save_schema(&self, path: impl AsRef<Path>) -> Result<()> {
        let content = serde_json::to_string_pretty(&self.inner.schema.schema()).map_err(|e| {
            UniError::Schema {
                message: e.to_string(),
            }
        })?;
        tokio::fs::write(path, content)
            .await
            .map_err(UniError::Io)?;
        Ok(())
    }

    /// Check if a label exists in the schema.
    pub async fn label_exists(&self, name: &str) -> Result<bool> {
        let schema = self.inner.schema.schema();
        Ok(element_active(schema.resolve_label(name).map(|l| &l.state)))
    }

    /// Check if an edge type exists in the schema.
    pub async fn edge_type_exists(&self, name: &str) -> Result<bool> {
        let schema = self.inner.schema.schema();
        Ok(element_active(
            schema.resolve_edge_type(name).map(|e| &e.state),
        ))
    }

    /// Get all label names.
    /// Returns the union of schema-registered labels (Active state) and labels
    /// discovered from data (for schemaless mode where labels may not be in the
    /// schema). This is consistent with `list_edge_types()` for schema labels
    /// while also supporting schemaless workflows.
    pub async fn list_labels(&self) -> Result<Vec<String>> {
        let mut all_labels = std::collections::HashSet::new();

        // Schema labels (covers schema-defined labels that may not have data yet)
        for (name, label) in self.inner.schema.schema().labels.iter() {
            if matches!(
                label.state,
                uni_common::core::schema::SchemaElementState::Active
            ) {
                all_labels.insert(name.clone());
            }
        }

        // Data labels (covers schemaless labels that aren't in the schema)
        let query = "MATCH (n) RETURN DISTINCT labels(n) AS labels";
        let result = self
            .inner
            .run_text(StatementRun::new(query, uni_common::Params::new()))
            .await?;
        for row in result.rows() {
            all_labels.extend(row.get::<Vec<String>>("labels")?);
        }

        Ok(all_labels.into_iter().collect())
    }

    /// Get all edge type names.
    pub async fn list_edge_types(&self) -> Result<Vec<String>> {
        Ok(self
            .inner
            .schema
            .schema()
            .edge_types
            .iter()
            .filter(|(_, e)| {
                matches!(
                    e.state,
                    uni_common::core::schema::SchemaElementState::Active
                )
            })
            .map(|(name, _)| name.clone())
            .collect())
    }

    // (schema-projection helpers `property_infos_for` / `index_infos_for`
    //  / `constraint_infos_for` are free functions defined above this impl.)

    /// Get detailed information about a label.
    pub async fn get_label_info(
        &self,
        name: &str,
    ) -> Result<Option<crate::api::schema::LabelInfo>> {
        let schema = self.inner.schema.schema();
        if let Some(label_meta) = schema.resolve_label(name) {
            // Row count via Cypher, matching `get_edge_type_info`.
            //
            // `backend.count_rows` reads flushed storage only, so a label whose
            // rows were still in the L0 buffers reported `count: 0` — a silent
            // wrong answer, and the reason a Python assertion on this value was
            // once weakened rather than fixed.
            //
            // This does not reintroduce #115: that fix moved the count off the
            // raw-dataset `open_raw()` path, whose `.lance` URI was wrong so it
            // reported 0 for *flushed* tables. Cypher is a third path and is
            // subject to neither failure.
            let quoted = quote_identifier(name);
            let query = format!("MATCH (n:{quoted}) RETURN count(n) AS cnt");
            let result = self
                .inner
                .run_text(StatementRun::new(&query, uni_common::Params::new()))
                .await?;
            let count = counted(&result)?;

            Ok(Some(crate::api::schema::LabelInfo {
                name: name.to_string(),
                count,
                properties: property_infos_for(&schema, name, label_property_is_indexed),
                indexes: index_infos_for(&schema, name, label_index_descriptor),
                constraints: constraint_infos_for(
                    &schema,
                    |c| matches!(&c.target, uni_common::core::schema::ConstraintTarget::Label(l) if l == name),
                ),
                description: label_meta.description.clone(),
            }))
        } else {
            Ok(None)
        }
    }

    /// Get detailed information about an edge type.
    pub async fn get_edge_type_info(
        &self,
        name: &str,
    ) -> Result<Option<crate::api::schema::EdgeTypeInfo>> {
        let schema = self.inner.schema.schema();
        let edge_meta = match schema.resolve_edge_type(name) {
            Some(meta) => meta,
            None => return Ok(None),
        };

        // Count edges via internal query.
        //
        // The Cypher round-trip is deliberate: unlike `count_rows` it sees the
        // L0 buffers as well as flushed storage, and it respects MVCC — the
        // main tables are append-only with `_deleted`/`_version` columns, so a
        // bare row count would include tombstones and superseded versions.
        //
        // The type name MUST be backtick-quoted. `relationship_types` in
        // `cypher.pest` accepts `identifier_or_keyword`, whose unquoted form is
        // `[A-Za-z_][A-Za-z0-9_]*` — so an unquoted interpolation is a parse
        // error for any name outside that shape, and
        // `validate_schema_element_name` admits far more than that: punctuation
        // (including `.`, which it documents as supported), leading digits, and
        // all non-ASCII. Paired with the `Err(_) => 0` this silently reported an
        // empty edge type instead of failing.
        let count = {
            let quoted = quote_identifier(name);
            let query = format!("MATCH ()-[r:{quoted}]->() RETURN count(r) AS cnt");
            let result = self
                .inner
                .run_text(StatementRun::new(&query, uni_common::Params::new()))
                .await?;
            counted(&result)?
        };

        let source_labels = edge_meta.src_labels.clone();
        let target_labels = edge_meta.dst_labels.clone();

        Ok(Some(crate::api::schema::EdgeTypeInfo {
            name: name.to_string(),
            count,
            source_labels,
            target_labels,
            properties: property_infos_for(&schema, name, edge_property_is_indexed),
            indexes: index_infos_for(&schema, name, edge_index_descriptor),
            constraints: constraint_infos_for(
                &schema,
                |c| matches!(&c.target, uni_common::core::schema::ConstraintTarget::EdgeType(et) if et == name),
            ),
            description: edge_meta.description.clone(),
        }))
    }
}

#[cfg(test)]
mod index_status_projection_tests {
    use super::{index_infos_for, label_index_descriptor};
    use uni_common::core::schema::{
        IndexDefinition, IndexMetadata, IndexStatus, ScalarIndexConfig, ScalarIndexType, Schema,
    };

    fn schema_with_index_status(status: IndexStatus) -> Schema {
        let mut schema = Schema::default();
        schema
            .indexes
            .push(IndexDefinition::Scalar(ScalarIndexConfig {
                name: "idx_person_age".to_string(),
                label: "Person".to_string(),
                properties: vec!["age".to_string()],
                index_type: ScalarIndexType::BTree,
                where_clause: None,
                metadata: IndexMetadata {
                    status,
                    ..IndexMetadata::default()
                },
                key: None,
            }));
        schema
    }

    /// The projection must report the status the schema actually holds.
    ///
    /// This previously hardcoded `"ONLINE"` for every index, so a failed or
    /// superseded build reported itself healthy — the same defect class as the
    /// index-build-status honesty fix, surviving on a second reporting path.
    #[test]
    fn projects_the_real_status_not_a_hardcoded_online() {
        for status in [
            IndexStatus::Online,
            IndexStatus::Building,
            IndexStatus::Stale,
            IndexStatus::Failed,
        ] {
            let expected = status.as_str();
            let schema = schema_with_index_status(status);
            let infos = index_infos_for(&schema, "Person", label_index_descriptor);
            assert_eq!(infos.len(), 1, "expected exactly one projected index");
            assert_eq!(
                infos[0].status, expected,
                "projection must not invent a status"
            );
        }
    }

    #[test]
    fn a_failed_index_never_reports_itself_online() {
        let schema = schema_with_index_status(IndexStatus::Failed);
        let infos = index_infos_for(&schema, "Person", label_index_descriptor);
        assert_ne!(infos[0].status, "ONLINE");
    }
}

#[cfg(test)]
mod counted_tests {
    use super::counted;
    use std::sync::Arc;
    use uni_common::Value;
    use uni_query::{QueryMetrics, QueryResult, Row};

    fn result(values: &[Value]) -> QueryResult {
        let columns = Arc::new(vec!["cnt".to_string()]);
        let rows = values
            .iter()
            .map(|v| Row::new(columns.clone(), vec![v.clone()]))
            .collect();
        QueryResult::new(columns, rows, Vec::new(), QueryMetrics::default())
    }

    #[test]
    fn a_count_that_cannot_be_read_is_not_zero() {
        assert_eq!(counted(&result(&[Value::Int(0)])).unwrap(), 0);
        assert_eq!(counted(&result(&[Value::Int(3)])).unwrap(), 3);
        assert!(counted(&result(&[])).is_err());
        assert!(counted(&result(&[Value::Null])).is_err());
        assert!(counted(&result(&[Value::Int(-1)])).is_err());
    }
}
