// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use anyhow::Result;
use std::collections::HashMap;
use uni_common::Value;
use uni_common::options::OptionMap;
use uni_common::vector_index_opts::{
    take_embedding_config, take_vector_index_type, take_vector_metric,
};
use uni_common::{
    UniError,
    core::schema::{
        ConstraintDeclaration, ConstraintTarget, ConstraintType, DataType, DistanceMetric,
        EmbeddingConfig, IndexDefinition, IndexStatus, RedeclaredProperty, ScalarIndexConfig,
        ScalarIndexType, Schema, SchemaDraft, VectorIndexConfig, VectorIndexType, dry_run_draft,
        no_widening, validate_identifier,
    },
};
use uni_store::runtime::writer::Writer;
use uni_store::storage::StorageManager;
use uni_store::storage::declared_values::DeclaredEntity;

use super::core::Executor;

/// The `config` map of `uni.schema.createLabel` / `createEdgeType`.
struct LabelConfig {
    properties: HashMap<String, PropertyConfig>,
    indexes: Vec<IndexConfig>,
    constraints: Vec<ConstraintConfig>,
    description: Option<String>,
}

/// One entry of a label config's `properties` map.
struct PropertyConfig {
    data_type: String,
    /// Stored nullability; see `required_for_writes`.
    nullable: bool,
    /// Declared `NOT NULL` over existing rows: stored nullable, enforced on
    /// every later write (`PropertyMeta::required_for_writes`).
    required_for_writes: bool,
    description: Option<String>,
}

/// What kind of index an [`IndexConfig`] declares, with the options of that
/// kind only.
enum IndexKindConfig {
    Vector {
        index_type: VectorIndexType,
        metric: DistanceMetric,
        embedding: Option<EmbeddingConfig>,
    },
    Scalar(ScalarIndexType),
    Inverted {
        normalize: bool,
        max_terms_per_doc: usize,
    },
    Sparse {
        quantize: bool,
        idf: bool,
        embedding: Option<EmbeddingConfig>,
    },
}

/// The config map of `uni.schema.createIndex`, or one entry of a label
/// config's `indexes` list.
struct IndexConfig {
    property: Option<String>,
    /// `type` as given, for the default index name.
    type_name: String,
    kind: IndexKindConfig,
    name: Option<String>,
}

/// One entry of a label config's `constraints` list.
struct ConstraintConfig {
    constraint_type: String,
    properties: Vec<String>,
    name: Option<String>,
}

/// The index types `uni.schema.createIndex` accepts (case-insensitive).
const PROCEDURE_INDEX_TYPES: &str =
    "VECTOR, SCALAR (or BTREE), HASH, BITMAP, LABEL_LIST, INVERTED, SPARSE";

/// Reads an index config map. `property` is taken from the map only when
/// `with_property` (a label config's `indexes` entry); `createIndex` takes it
/// as an argument.
fn parse_index_config(value: &Value, with_property: bool, context: &str) -> Result<IndexConfig> {
    let mut opts = OptionMap::from_value(context, value)?;
    let property = if with_property {
        opts.take::<String>("property")?
    } else {
        None
    };
    let name = opts.take::<String>("name")?;
    let type_name: String = opts.require("type")?;
    let upper = type_name.to_uppercase();
    opts.set_mode(format!("type '{type_name}'"));
    let kind = match upper.as_str() {
        "VECTOR" => IndexKindConfig::Vector {
            index_type: take_vector_index_type(&mut opts, "algorithm")?,
            metric: take_vector_metric(&mut opts)?,
            embedding: take_embedding_config(&mut opts)?,
        },
        "SCALAR" | "BTREE" => IndexKindConfig::Scalar(ScalarIndexType::BTree),
        "HASH" => IndexKindConfig::Scalar(ScalarIndexType::Hash),
        "BITMAP" => IndexKindConfig::Scalar(ScalarIndexType::Bitmap),
        "LABEL_LIST" | "LABELLIST" => IndexKindConfig::Scalar(ScalarIndexType::LabelList),
        "INVERTED" => IndexKindConfig::Inverted {
            normalize: opts.take_or("normalize", true)?,
            max_terms_per_doc: opts
                .take_in::<usize, _>("max_terms_per_doc", 1..)?
                .unwrap_or(10_000),
        },
        "SPARSE" => IndexKindConfig::Sparse {
            // 8-bit weight quantization (default on).
            quantize: opts.take_or("quantize", true)?,
            // IDF query-weight modifier (default off, #120).
            idf: opts.take_or("idf", false)?,
            embedding: take_embedding_config(&mut opts)?,
        },
        _ => {
            return Err(UniError::InvalidArgument {
                arg: "type".into(),
                message: format!(
                    "Unsupported index type: {type_name} (expected one of {PROCEDURE_INDEX_TYPES})"
                ),
            }
            .into());
        }
    };
    opts.finish()?;
    Ok(IndexConfig {
        property,
        type_name,
        kind,
        name,
    })
}

/// Reads the `config` map of `create_label` / `create_edge_type`; every key
/// it does not read, at any depth, is refused.
///
/// `indexes` is for a label: an index is on the properties of nodes, and there
/// is none on those of relationships.
fn parse_label_config(
    config_val: &Value,
    context: &str,
    entity: DeclaredEntity,
) -> Result<LabelConfig> {
    let mut opts = OptionMap::from_value(context, config_val)?;
    let mut properties = HashMap::new();
    if let Some(props) = opts.take_map("properties")? {
        // A map keyed by property name: every key is data, so it is read
        // whole and each entry parsed as its own map.
        let names: Vec<String> = props.remaining_keys();
        let mut props = props;
        for prop_name in names {
            let Some(entry) = props.take_value(&prop_name) else {
                return Err(props
                    .invalid(&prop_name, "must be a map such as {type: 'STRING'}")
                    .into());
            };
            let mut p = props.sub_map(&prop_name, entry)?;
            let config = PropertyConfig {
                data_type: p.require("type")?,
                nullable: p.take_or("nullable", true)?,
                // Decided against the rows the entity holds, at declaration.
                required_for_writes: false,
                description: p.take("description")?,
            };
            p.finish()?;
            properties.insert(prop_name, config);
        }
        props.finish()?;
    }
    let mut indexes = Vec::new();
    if let Some(list) = opts.take_value("indexes") {
        if matches!(entity, DeclaredEntity::EdgeType) {
            return Err(opts
                .invalid(
                    "indexes",
                    "is for a label: the properties of a relationship type cannot be indexed",
                )
                .into());
        }
        let Value::List(items) = list.as_ref() else {
            return Err(opts
                .invalid("indexes", "must be a list of index maps")
                .into());
        };
        for item in items {
            indexes.push(parse_index_config(
                item,
                true,
                &format!("{context} indexes"),
            )?);
        }
    }
    let mut constraints = Vec::new();
    if let Some(list) = opts.take_value("constraints") {
        let Value::List(items) = list.as_ref() else {
            return Err(opts
                .invalid("constraints", "must be a list of constraint maps")
                .into());
        };
        for item in items {
            let mut c = OptionMap::from_value(format!("{context} constraints"), item)?;
            let config = ConstraintConfig {
                constraint_type: c.require("type")?,
                properties: c.require("properties")?,
                name: c.take("name")?,
            };
            c.finish()?;
            constraints.push(config);
        }
    }
    let description = opts.take("description")?;
    opts.finish()?;
    Ok(LabelConfig {
        properties,
        indexes,
        constraints,
        description,
    })
}

/// Register every declared property against `name` (a label or an edge type)
/// on `draft`.
fn add_properties(
    draft: &mut SchemaDraft<'_>,
    name: &str,
    properties: &HashMap<String, PropertyConfig>,
) -> Result<()> {
    for (prop_name, prop_config) in properties {
        validate_identifier(prop_name)?;
        let data_type = parse_data_type(&prop_config.data_type)?;
        draft.add_property_with_desc(
            name,
            prop_name,
            data_type,
            prop_config.nullable,
            prop_config.description.clone(),
        )?;
        draft.set_required_for_writes(name, prop_name, prop_config.required_for_writes)?;
    }
    Ok(())
}

/// The `(entity, property)` pairs `prepare_declaration` widened for
/// `properties`, for [`uni_common::core::schema::SchemaChangeSet::ensure_widened`].
///
/// Collected, not a lazy iterator: the pairs are moved into the `transact`
/// future, and an iterator adapter's closure there makes the future's type
/// depend on a closure over borrowed lifetimes, which fails the higher-ranked
/// `Send` check where it is spawned ("FnOnce is not general enough").
fn widened_pairs<'a>(
    name: &'a str,
    properties: &'a HashMap<String, PropertyConfig>,
) -> Vec<(&'a str, &'a str)> {
    properties
        .keys()
        .map(move |prop| (name, prop.as_str()))
        .collect()
}

/// The storage half of declaring `properties` on `name`, before the catalog
/// change: take the writer's declaration lock (returned, to be held until the
/// catalog change is made), flush the entity's committed L0, refuse values the
/// declared types cannot hold, and widen / convert storage. Mirrors
/// `SchemaBuilder::apply`.
async fn prepare_declaration(
    storage: &StorageManager,
    writer: Option<&Writer>,
    name: &str,
    kind: DeclaredEntity,
    properties: &HashMap<String, PropertyConfig>,
) -> Result<Option<uni_store::runtime::DeclarationLock>> {
    // A label may also get properties from an edge type of its name.
    if properties.is_empty() && storage.inherited_by_new_label(name).is_empty() {
        return Ok(None);
    }
    let mut declared = Vec::with_capacity(properties.len());
    for (prop_name, prop_config) in properties {
        declared.push((prop_name.clone(), parse_data_type(&prop_config.data_type)?));
    }
    let held = match writer {
        Some(writer) => {
            let held = writer.declaration_lock().await?;
            writer.flush_before_declaration(&held, &[name]).await?;
            Some(held)
        }
        None => None,
    };
    storage.check_declared_values(name, kind, &declared).await?;
    storage
        .widen_for_checked_properties(name, kind, &declared)
        .await?;
    Ok(held)
}

/// Before `uni.schema.createLabel` or `createEdgeType` of a `name` that was
/// dropped: takes away what the dropped one left.
///
/// Call it before the schema change is announced; see
/// `Writer::forget_dropped`.
///
/// # Errors
/// The config is refused, or as `Writer::forget_dropped`.
pub async fn forget_dropped(
    exec: &Executor,
    name: &str,
    entity: DeclaredEntity,
    config: &Value,
) -> Result<()> {
    let (target, procedure) = match entity {
        DeclaredEntity::Label => (
            ConstraintTarget::Label(name.to_string()),
            "uni.schema.createLabel",
        ),
        DeclaredEntity::EdgeType => (
            ConstraintTarget::EdgeType(name.to_string()),
            "uni.schema.createEdgeType",
        ),
    };
    let schema = exec.storage.schema_manager().schema();
    if schema.left_by_dropped(&target, &[]).is_empty() {
        return Ok(());
    }
    let config = parse_label_config(config, procedure, entity)?;
    let mut properties = Vec::with_capacity(config.properties.len());
    for (property, declared) in &config.properties {
        properties.push(RedeclaredProperty {
            name: property.clone(),
            data_type: parse_data_type(&declared.data_type)?,
            nullable: declared.nullable,
        });
    }
    exec.forget_dropped(&target, &properties).await
}

/// `uni.schema.createLabel`.
///
/// The label may already hold vertices created schemaless and flushed into the
/// main table only; they are copied into the new label's table before its
/// indexes are built (#304). `writer` supplies the flush barrier that copy
/// needs; see `Writer::backfill_declared_label`.
pub async fn create_label(
    exec: &Executor,
    writer: Option<&Writer>,
    name: &str,
    config_val: &Value,
) -> Result<bool> {
    let storage = &*exec.storage;
    validate_identifier(name)?;

    if storage.schema_manager().schema().declares_label(name) {
        return Err(UniError::LabelAlreadyExists {
            label: name.to_string(),
        }
        .into());
    }

    let mut config =
        parse_label_config(config_val, "uni.schema.createLabel", DeclaredEntity::Label)?;

    // Rows that already carry the label cannot satisfy a NOT NULL property,
    // so it is stored nullable and enforced on later writes, as
    // `SchemaBuilder::apply` does.
    let l0 = writer.map(|w| w.committed_l0_context()).unwrap_or_default();
    for (prop_name, prop_config) in config.properties.iter_mut() {
        let declared_nullable = prop_config.nullable;
        prop_config.nullable = storage
            .new_property_nullability(name, prop_name, declared_nullable, &l0)
            .await?;
        prop_config.required_for_writes = !declared_nullable && prop_config.nullable;
    }

    // Existing schemaless values must fit the declared types, or the backfill
    // would store them as NULL; refused before anything changes. See
    // `StorageManager::check_declared_values`.
    let mut declaration_lock = prepare_declaration(
        storage,
        writer,
        name,
        DeclaredEntity::Label,
        &config.properties,
    )
    .await?;

    // Label, properties and constraints are built on a draft and published
    // together, after every one of them (and every index definition, checked
    // on a scratch copy) is accepted: a refusal leaves no label behind for a
    // later commit to persist. Index definitions are registered after the
    // backfill, as before, so the backfill writes the label table without
    // them.
    let description = config.description.clone();
    let widened = widened_pairs(name, &config.properties);
    let mut build = |draft: &mut SchemaDraft<'_>| -> Result<()> {
        draft.add_label_with_desc(name, description.clone())?;
        add_properties(draft, name, &config.properties)?;
        for c in &config.constraints {
            declare_constraint(draft, name, c, true)?;
        }
        let mut scratch = draft.schema().clone();
        let mut check = SchemaDraft::new(&mut scratch);
        for idx in &config.indexes {
            if idx.property.is_none() {
                return Err(UniError::InvalidArgument {
                    arg: "indexes".into(),
                    message: "Property name required for index definition".into(),
                }
                .into());
            }
            let def = index_definition(check.schema(), name, idx)?;
            // What the build would refuse from the schema alone is refused
            // before the label is published.
            uni_store::storage::index_manager::check_index_declaration(check.schema(), &def)?;
            check.add_index(def)?;
        }
        Ok(())
    };
    // The constraints are checked against the rows the label already holds
    // (created schemaless) before anything is recorded.
    let base = storage.schema_manager().schema();
    let added = base.constraints_added_in(&dry_run_draft(&base, build)?);
    exec.prepare_constraint_declaration(&mut declaration_lock, &added)
        .await?;

    // The marker precedes the live catalog; see `mark_label_backfill_pending`.
    storage.mark_label_backfill_pending(name).await?;

    storage
        .schema_manager()
        .transact(&mut build, |changes| async move {
            changes.ensure_widened(widened)
        })
        .await?;

    // Commits from here re-validate against the declaration.
    drop(declaration_lock);
    match writer {
        Some(writer) => writer.backfill_declared_label(name).await?,
        None => storage.backfill_declared_label(name).await?,
    };

    // One index that cannot be built does not stop the others.
    let mut first_error = None;
    for idx in &config.indexes {
        if let Err(e) = create_index_internal(storage, name, idx).await {
            first_error.get_or_insert(e);
        }
    }

    storage.schema_manager().save_if_dirty().await?;
    storage.clear_label_backfill_marker(name).await?;
    first_error.map_or(Ok(true), Err)
}

/// `uni.schema.createEdgeType`.
///
/// # Errors
/// The type is declared already (`UniError::EdgeTypeAlreadyExists`), the config
/// is refused, or what is stored under the type contradicts it.
pub async fn create_edge_type(
    exec: &Executor,
    writer: Option<&Writer>,
    name: &str,
    src_labels: Vec<String>,
    dst_labels: Vec<String>,
    config_val: &Value,
) -> Result<bool> {
    let storage = &*exec.storage;
    validate_identifier(name)?;
    if storage.schema_manager().schema().declares_edge_type(name) {
        return Err(UniError::EdgeTypeAlreadyExists {
            edge_type: name.to_string(),
        }
        .into());
    }

    let mut config = parse_label_config(
        config_val,
        "uni.schema.createEdgeType",
        DeclaredEntity::EdgeType,
    )?;

    // Relationships written under the type schemaless keep their values,
    // which must fit the declared types; see `prepare_declaration`.
    let mut declaration_lock = prepare_declaration(
        storage,
        writer,
        name,
        DeclaredEntity::EdgeType,
        &config.properties,
    )
    .await?;

    // Relationships already written under the type cannot satisfy a NOT NULL
    // property, so it is stored nullable and enforced on later writes, as
    // for a label.
    let l0 = writer.map(|w| w.committed_l0_context()).unwrap_or_default();
    for (prop_name, prop_config) in config.properties.iter_mut() {
        let declared_nullable = prop_config.nullable;
        prop_config.nullable = storage
            .new_property_nullability(name, prop_name, declared_nullable, &l0)
            .await?;
        prop_config.required_for_writes = !declared_nullable && prop_config.nullable;
    }

    let widened = widened_pairs(name, &config.properties);
    let mut build = |draft: &mut SchemaDraft<'_>| -> Result<()> {
        draft.add_edge_type_with_desc(
            name,
            src_labels.clone(),
            dst_labels.clone(),
            config.description.clone(),
        )?;
        add_properties(draft, name, &config.properties)?;
        for c in &config.constraints {
            declare_constraint(draft, name, c, false)?;
        }
        Ok(())
    };
    // The constraints are checked against the relationships the type already
    // holds (written schemaless) before anything is recorded.
    let base = storage.schema_manager().schema();
    let added = base.constraints_added_in(&dry_run_draft(&base, build)?);
    exec.prepare_constraint_declaration(&mut declaration_lock, &added)
        .await?;
    storage
        .schema_manager()
        .transact(&mut build, |changes| async move {
            changes.ensure_widened(widened)
        })
        .await?;
    drop(declaration_lock);
    Ok(true)
}

pub async fn create_index(
    storage: &StorageManager,
    label: &str,
    property: &str,
    config_val: &Value,
) -> Result<bool> {
    let mut config = parse_index_config(config_val, false, "uni.schema.createIndex")?;

    // Override property from args
    config.property = Some(property.to_string());

    create_index_internal(storage, label, &config).await?;
    storage.schema_manager().save_if_dirty().await?;
    Ok(true)
}

/// `uni.schema.createConstraint(target, type, properties)`.
///
/// `target` names a declared label or a declared edge type; a name declared
/// as both is refused as ambiguous (use Cypher `CREATE CONSTRAINT ... ON
/// (n:L)` or `ON ()-[r:T]-()`). The constraint is checked against the rows
/// the target already holds before it is recorded.
///
/// # Errors
/// An unknown or ambiguous target, an unsupported type, a constraint the
/// catalog cannot record (`Schema::name_new_constraint`), or an existing row
/// that violates it (`UniError::Constraint`).
pub async fn create_constraint(
    exec: &Executor,
    target_name: &str,
    constraint_type: &str,
    properties: Vec<String>,
) -> Result<bool> {
    let storage = &*exec.storage;
    exec.refuse_constraint_ddl_on_fork()?;
    let config = ConstraintConfig {
        constraint_type: constraint_type.to_string(),
        properties,
        name: None,
    };
    let is_label = {
        let schema = storage.schema_manager().schema();
        match (
            schema.resolve_label(target_name).is_some(),
            schema.resolve_edge_type(target_name).is_some(),
        ) {
            (true, false) => true,
            (false, true) => false,
            (true, true) => {
                return Err(UniError::InvalidArgument {
                    arg: "label".into(),
                    message: format!(
                        "'{target_name}' is declared both as a label and as an edge type; \
                         use CREATE CONSTRAINT ... ON (n:{target_name}) or \
                         ON ()-[r:{target_name}]-() to say which"
                    ),
                }
                .into());
            }
            // Neither: refused by `name_new_constraint` with what to declare.
            (false, false) => true,
        }
    };
    let mut build = |draft: &mut SchemaDraft<'_>| -> Result<()> {
        declare_constraint(draft, target_name, &config, is_label)
    };
    let base = storage.schema_manager().schema();
    let added = base.constraints_added_in(&dry_run_draft(&base, build)?);
    let mut held = None;
    exec.prepare_constraint_declaration(&mut held, &added)
        .await?;
    storage
        .schema_manager()
        .transact(&mut build, no_widening)
        .await?;
    drop(held);
    Ok(true)
}

/// `uni.schema.dropLabel`.
///
/// # Errors
/// The label is not declared, or the catalog save fails.
pub async fn drop_label(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_label(name, false), no_widening)
        .await?;
    Ok(true)
}

/// `uni.schema.dropEdgeType`.
///
/// # Errors
/// The edge type is not declared, or the catalog save fails.
pub async fn drop_edge_type(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_edge_type(name, false), no_widening)
        .await?;
    Ok(true)
}

/// `uni.schema.dropIndex`: what `DROP INDEX` does.
///
/// # Errors
/// As [`uni_store::storage::IndexManager::drop_index`].
pub async fn drop_index(storage: &StorageManager, name: &str) -> Result<bool> {
    storage.index_manager().drop_index(name).await?;
    Ok(true)
}

/// `uni.schema.dropConstraint`.
///
/// # Errors
/// No constraint has the name, or the catalog save fails.
pub async fn drop_constraint(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_constraint(name, false), no_widening)
        .await?;
    Ok(true)
}

// Internal helpers

/// Registers the index `config` describes on `label` (through
/// [`uni_common::core::schema::SchemaManager::transact`]) and builds it.
async fn create_index_internal(
    storage: &StorageManager,
    label: &str,
    config: &IndexConfig,
) -> Result<()> {
    // A dropped index may have left what this one could be taken for. Asked
    // first, so that a refused declaration changes nothing in storage.
    {
        let schema = storage.schema_manager().schema();
        let def = index_definition(&schema, label, config)?;
        uni_store::storage::index_manager::check_index_declaration(&schema, &def)?;
        storage.index_manager().clear_leftovers(&[def]).await?;
    }
    // As registered: a scalar index's key is resolved there. What the build
    // would refuse from the schema alone is refused before it is recorded.
    let def = storage
        .schema_manager()
        .transact(
            |draft| {
                let mut def = index_definition(draft.schema(), label, config)?;
                uni_store::storage::index_manager::check_index_declaration(draft.schema(), &def)?;
                // The catalog never holds the sentinel for "not named".
                if let IndexDefinition::Vector(cfg) = &mut def {
                    uni_store::storage::index_manager::resolve_declared_vector_index(
                        draft.schema(),
                        cfg,
                    );
                }
                uni_store::storage::index_manager::mark_unbuilt(&mut def);
                draft.add_index(def.clone())?;
                Ok(draft.get_index(def.name()).unwrap_or(def))
            },
            no_widening,
        )
        .await?;
    // The catalog holds the index now: a failed build records it as not built,
    // not the ONLINE of the declaration. One the storage engine refused is
    // recorded `STALE` by the build.
    let name = def.name().to_string();
    if let Err(e) = build_index(storage, label, def).await {
        let is_recorded = storage
            .schema_manager()
            .get_index(&name)
            .is_some_and(|index| index.metadata().status == IndexStatus::Stale);
        if !is_recorded {
            storage
                .index_manager()
                .record_failed_builds(&[name.as_str()], &e)
                .await;
        }
        return Err(e);
    }
    Ok(())
}

/// The definition of the index `config` describes on `label`, as `schema`
/// declares the label's properties. Refuses an index without a property and
/// an unsupported type.
fn index_definition(schema: &Schema, label: &str, config: &IndexConfig) -> Result<IndexDefinition> {
    let prop_name = config
        .property
        .as_ref()
        .ok_or_else(|| UniError::InvalidArgument {
            arg: "property".into(),
            message: "Property is missing".into(),
        })?;

    let index_name = config.name.clone().unwrap_or_else(|| {
        format!(
            "{}_{}_{}",
            label,
            prop_name,
            config.type_name.to_lowercase()
        )
    });

    let def = match &config.kind {
        IndexKindConfig::Vector {
            index_type,
            metric,
            embedding,
        } => IndexDefinition::Vector(VectorIndexConfig {
            name: index_name,
            label: label.to_string(),
            property: prop_name.clone(),
            index_type: index_type.clone(),
            metric: metric.clone(),
            embedding_config: embedding.clone(),
            metadata: Default::default(),
            default_refine_factor: None,
        }),
        IndexKindConfig::Scalar(index_type) => IndexDefinition::Scalar(ScalarIndexConfig {
            name: index_name,
            label: label.to_string(),
            properties: vec![prop_name.clone()],
            index_type: index_type.clone(),
            where_clause: None,
            metadata: Default::default(),
            key: None,
        }),
        IndexKindConfig::Inverted {
            normalize,
            max_terms_per_doc,
        } => IndexDefinition::Inverted(uni_common::core::schema::InvertedIndexConfig {
            name: index_name,
            label: label.to_string(),
            property: prop_name.clone(),
            normalize: *normalize,
            max_terms_per_doc: *max_terms_per_doc,
            metadata: Default::default(),
        }),
        IndexKindConfig::Sparse {
            quantize,
            idf,
            embedding,
        } => {
            // The term-space cardinality comes from the declared
            // `DataType::SparseVector { dimensions }` of the column.
            let dimensions = schema
                .properties
                .get(label)
                .and_then(|props| props.get(prop_name))
                .and_then(|meta| match &meta.r#type {
                    uni_common::DataType::SparseVector { dimensions } => Some(*dimensions),
                    _ => None,
                })
                .ok_or_else(|| UniError::InvalidArgument {
                    arg: "property".into(),
                    message: format!(
                        "Property '{prop_name}' is not a SparseVector column; cannot create a sparse index"
                    ),
                })?;
            IndexDefinition::Sparse(uni_common::core::schema::SparseVectorIndexConfig {
                name: index_name,
                label: label.to_string(),
                property: prop_name.clone(),
                dimensions,
                quantize: *quantize,
                idf_modifier: *idf,
                embedding_config: embedding.clone(),
                metadata: Default::default(),
            })
        }
    };

    Ok(def)
}

/// Builds the registered index `def` on `label`.
async fn build_index(storage: &StorageManager, label: &str, def: IndexDefinition) -> Result<()> {
    let idx_mgr = storage.index_manager();
    match def {
        // Vector indexes ALWAYS build, matching the DDL `CREATE VECTOR INDEX` path:
        // `create_vector_index` handles an empty/not-yet-created dataset gracefully, and
        // MUVERA must register (+ backfill when data exists) its derived FDE column even
        // before any rows exist (create-before-ingest). `prepare_muvera_index` is a no-op
        // for non-MUVERA vector indexes.
        IndexDefinition::Vector(cfg) => {
            idx_mgr.create_vector_index(cfg).await?;
        }
        // Sparse ALSO always builds, like Vector: `create_sparse_vector_index`
        // handles an empty table (create-before-ingest → populated on flush) and
        // backfills already-flushed rows via the storage *backend*. It must NOT be
        // gated by the raw-dataset `count` below, which reads 0 for a flushed
        // LanceDB-managed table (the table is not at the raw `{base}/vertices_<L>`
        // path); that gate would silently leave the index empty after a flush.
        IndexDefinition::Sparse(cfg) => {
            idx_mgr.create_sparse_vector_index(cfg).await?;
        }
        // Likewise, and its build is what makes it `Online`.
        IndexDefinition::Inverted(cfg) => {
            idx_mgr.create_inverted_index(cfg).await?;
        }
        // A keyed scalar index (DATETIME, TIME, BTIC, a MAP key path) also
        // always builds, as the DDL path does: before data, the create
        // registers its key columns, so every flush fills them. Recorded
        // only, its columns stayed unregistered and the flush left it for
        // the next writable open.
        IndexDefinition::Scalar(cfg) if cfg.key.is_some() => {
            idx_mgr.create_scalar_index(cfg).await?;
        }
        // Remaining non-vector indexes keep the build-if-data-exists optimization.
        other => {
            // Build-if-data-exists gate, read through the `StorageBackend`
            // (correct `.lance` path). With the prior raw-dataset read this
            // counted 0 for any flushed table, so the physical index was
            // silently skipped after a flush (#115). A not-yet-flushed table
            // legitimately has no rows here and is populated on the next flush.
            let backend = storage.backend();
            let table = uni_store::backend::table_names::vertex_table_name(label);
            let count = if backend.table_exists(&table).await? {
                backend.count_rows(&table, None).await?
            } else {
                0
            };
            if count > 0 {
                match other {
                    IndexDefinition::Scalar(cfg) => idx_mgr.create_scalar_index(cfg).await?,
                    IndexDefinition::FullText(cfg) => idx_mgr.create_fts_index(cfg).await?,
                    IndexDefinition::JsonFullText(cfg) => {
                        idx_mgr.create_json_fts_index(cfg).await?
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

/// The constraint `config` describes on `target_name`.
/// Records the constraint `config` declares on `target_name` (a label when
/// `is_label`, else an edge type), named and validated by
/// `Schema::name_new_constraint`.
///
/// An unnamed constraint gets the name every surface gives it
/// (`Constraint::derived_name`); re-declaring a rule the catalog records is a
/// no-op.
fn declare_constraint(
    draft: &mut SchemaDraft<'_>,
    target_name: &str,
    config: &ConstraintConfig,
    is_label: bool,
) -> Result<()> {
    let constraint_type = match config.constraint_type.to_uppercase().as_str() {
        "UNIQUE" => ConstraintType::Unique {
            properties: config.properties.clone(),
        },
        // Accept "NODE_KEY", "NODEKEY", and "NODE KEY" spellings for parity with
        // the Cypher `IS NODE KEY` form.
        "NODE_KEY" | "NODEKEY" | "NODE KEY" => ConstraintType::NodeKey {
            properties: config.properties.clone(),
        },
        "EXISTS" => {
            if config.properties.len() != 1 {
                return Err(UniError::InvalidArgument {
                    arg: "properties".into(),
                    message: "EXISTS constraint requires exactly one property".into(),
                }
                .into());
            }
            ConstraintType::Exists {
                property: config.properties[0].clone(),
            }
        }
        _ => {
            return Err(UniError::InvalidArgument {
                arg: "type".into(),
                message: format!(
                    "Unsupported constraint type: {}; use UNIQUE, NODE_KEY or EXISTS (a CHECK \
                     constraint is declared with Cypher CREATE CONSTRAINT)",
                    config.constraint_type
                ),
            }
            .into());
        }
    };
    let target = if is_label {
        ConstraintTarget::Label(target_name.to_string())
    } else {
        ConstraintTarget::EdgeType(target_name.to_string())
    };
    let decision = draft.schema().name_new_constraint(
        config.name.as_deref(),
        target,
        constraint_type,
        true,
    )?;
    if let ConstraintDeclaration::Add(constraint) = decision {
        draft.add_constraint(constraint)?;
    }
    Ok(())
}

fn parse_data_type(s: &str) -> Result<DataType> {
    uni_common::core::schema::check_type_nesting(s)?;
    let s = s.trim();
    if s.to_uppercase().starts_with("LIST<") && s.ends_with('>') {
        let inner = &s[5..s.len() - 1];
        let inner_type = parse_data_type(inner)?;
        return Ok(DataType::List(Box::new(inner_type)));
    }
    if s.to_uppercase().starts_with("MAP<") && s.ends_with('>') {
        let (k_str, v_str) = split_map_kv(&s[4..s.len() - 1])?;
        let key_type = parse_data_type(&k_str)?;
        if !matches!(key_type, DataType::String) {
            return Err(UniError::InvalidArgument {
                arg: "type".into(),
                message: format!("MAP key type must be STRING, got: {k_str}"),
            }
            .into());
        }
        let value_type = parse_data_type(&v_str)?;
        return Ok(DataType::Map(Box::new(key_type), Box::new(value_type)));
    }

    // `VECTOR(N)`: a vector column has a fixed width, and an index over it
    // is built for that width.
    let upper = s.to_uppercase();
    if let Some(rest) = upper.strip_prefix("VECTOR") {
        let dims = rest
            .trim()
            .strip_prefix('(')
            .and_then(|r| r.strip_suffix(')'))
            .and_then(|n| n.trim().parse::<usize>().ok())
            .filter(|&n| n > 0);
        return match dims {
            Some(dimensions) => Ok(DataType::Vector { dimensions }),
            None => Err(UniError::InvalidArgument {
                arg: "type".into(),
                message: format!(
                    "{s}: a vector type needs a positive dimension, for example VECTOR(384)"
                ),
            }
            .into()),
        };
    }

    match upper.as_str() {
        "STRING" | "UTF8" => Ok(DataType::String),
        "INT" | "INTEGER" | "INT64" => Ok(DataType::Int64),
        "INT32" => Ok(DataType::Int32),
        "FLOAT" | "FLOAT64" | "DOUBLE" => Ok(DataType::Float64),
        "FLOAT32" => Ok(DataType::Float32),
        "BOOL" | "BOOLEAN" => Ok(DataType::Bool),
        "DATETIME" => Ok(DataType::DateTime),
        "DATE" => Ok(DataType::Date),
        "BTIC" => Ok(DataType::Btic),
        _ => Err(UniError::InvalidArgument {
            arg: "type".into(),
            message: format!("Unknown data type: {}", s),
        }
        .into()),
    }
}

/// Split a `MAP<K, V>` inner string on the top-level comma, respecting `<>`/`()` depth so
/// nested value types split at the right comma. Returns trimmed `(key, value)` strings.
fn split_map_kv(inner: &str) -> Result<(String, String)> {
    let mut depth = 0i32;
    for (i, c) in inner.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                let k = inner[..i].trim();
                let v = inner[i + 1..].trim();
                if k.is_empty() || v.is_empty() {
                    return Err(UniError::InvalidArgument {
                        arg: "type".into(),
                        message: "MAP<K,V> requires both a key and a value type".into(),
                    }
                    .into());
                }
                return Ok((k.to_string(), v.to_string()));
            }
            _ => {}
        }
    }
    Err(UniError::InvalidArgument {
        arg: "type".into(),
        message: "MAP<K,V> requires a comma separating key and value types".into(),
    }
    .into())
}
