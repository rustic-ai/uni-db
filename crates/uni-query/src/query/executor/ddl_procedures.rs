// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use anyhow::Result;
use serde::Deserialize;
use std::collections::HashMap;
use uni_common::Value;
use uni_common::{
    UniError,
    core::schema::{
        ConstraintDeclaration, ConstraintTarget, ConstraintType, DataType, EmbeddingConfig,
        IndexDefinition, ScalarIndexConfig, ScalarIndexType, Schema, SchemaDraft,
        VectorIndexConfig, dry_run_draft, no_widening, validate_identifier,
    },
};
use uni_store::runtime::writer::Writer;
use uni_store::storage::StorageManager;
use uni_store::storage::declared_values::DeclaredEntity;

use super::core::Executor;

#[derive(Deserialize)]
struct LabelConfig {
    #[serde(default)]
    properties: HashMap<String, PropertyConfig>,
    #[serde(default)]
    indexes: Vec<IndexConfig>,
    #[serde(default)]
    constraints: Vec<ConstraintConfig>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Deserialize)]
struct PropertyConfig {
    #[serde(rename = "type")]
    data_type: String,
    #[serde(default = "default_nullable")]
    nullable: bool,
    #[serde(default)]
    pub description: Option<String>,
}

fn default_nullable() -> bool {
    true
}

#[derive(Deserialize)]
struct IndexConfig {
    property: Option<String>,
    #[serde(rename = "type")]
    index_type: String,
    // Vector specific
    #[expect(dead_code)]
    dimensions: Option<usize>,
    metric: Option<String>,
    algorithm: Option<String>,
    partitions: Option<u32>,
    m: Option<u32>,
    ef_construction: Option<u32>,
    sub_vectors: Option<u32>,
    num_bits: Option<u8>,
    // MUVERA-specific (algorithm == "muvera"): FDE encoder params + inner ANN type.
    k_sim: Option<u32>,
    reps: Option<u32>,
    d_proj: Option<u32>,
    seed: Option<u64>,
    inner: Option<String>,
    embedding: Option<EmbeddingOptions>,
    // Sparse-specific: 8-bit weight quantization (default on).
    quantize: Option<bool>,
    // Sparse-specific: IDF query-weight modifier (default off, #120).
    idf: Option<bool>,
    // Generic
    name: Option<String>,
}

/// Embedding configuration for vector indexes via procedure API.
#[derive(Deserialize)]
struct EmbeddingOptions {
    alias: String,
    source: Vec<String>,
    #[serde(default = "default_batch_size")]
    batch_size: usize,
    #[serde(default)]
    document_prefix: Option<String>,
    #[serde(default)]
    query_prefix: Option<String>,
}

fn default_batch_size() -> usize {
    32
}

#[derive(Deserialize)]
struct ConstraintConfig {
    #[serde(rename = "type")]
    constraint_type: String,
    properties: Vec<String>,
    name: Option<String>,
}

/// Deserialize the `config` map of `create_label` / `create_edge_type`.
fn parse_label_config(config_val: &Value) -> Result<LabelConfig> {
    let json_val: serde_json::Value = config_val.clone().into();
    serde_json::from_value(json_val).map_err(|e| {
        UniError::InvalidArgument {
            arg: "config".to_string(),
            message: e.to_string(),
        }
        .into()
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
    if properties.is_empty() {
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

    if storage.schema_manager().schema().labels.contains_key(name) {
        return Err(UniError::LabelAlreadyExists {
            label: name.to_string(),
        }
        .into());
    }

    let mut config = parse_label_config(config_val)?;

    // Rows that already carry the label cannot satisfy a NOT NULL property,
    // so it is recorded nullable, as `SchemaBuilder::apply` does.
    let l0 = writer.map(|w| w.committed_l0_context()).unwrap_or_default();
    for (prop_name, prop_config) in config.properties.iter_mut() {
        prop_config.nullable = storage
            .new_property_nullability(name, prop_name, prop_config.nullable, &l0)
            .await?;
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

    // Add indexes
    for idx in &config.indexes {
        create_index_internal(storage, name, idx).await?;
    }

    storage.schema_manager().save_if_dirty().await?;
    storage.clear_label_backfill_marker(name).await?;
    Ok(true)
}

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

    let config = parse_label_config(config_val)?;

    // Relationships written under the type schemaless keep their values,
    // which must fit the declared types; see `prepare_declaration`.
    let mut declaration_lock = if storage
        .schema_manager()
        .schema()
        .edge_types
        .contains_key(name)
    {
        None
    } else {
        prepare_declaration(
            storage,
            writer,
            name,
            DeclaredEntity::EdgeType,
            &config.properties,
        )
        .await?
    };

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
    let json_val: serde_json::Value = config_val.clone().into();
    let mut config: IndexConfig =
        serde_json::from_value(json_val).map_err(|e| UniError::InvalidArgument {
            arg: "config".to_string(),
            message: e.to_string(),
        })?;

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
            schema.labels.contains_key(target_name),
            schema.edge_types.contains_key(target_name),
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

pub async fn drop_label(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_label(name, true), no_widening)
        .await?;
    Ok(true)
}

pub async fn drop_edge_type(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_edge_type(name, true), no_widening)
        .await?;
    Ok(true)
}

pub async fn drop_index(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.remove_index(name), no_widening)
        .await?;
    Ok(true)
}

pub async fn drop_constraint(storage: &StorageManager, name: &str) -> Result<bool> {
    storage
        .schema_manager()
        .transact(|draft| draft.drop_constraint(name, true), no_widening)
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
    // As registered: a scalar index's key is resolved there.
    let def = storage
        .schema_manager()
        .transact(
            |draft| {
                let def = index_definition(draft.schema(), label, config)?;
                draft.add_index(def.clone())?;
                Ok(draft.get_index(def.name()).unwrap_or(def))
            },
            no_widening,
        )
        .await?;
    build_index(storage, label, def).await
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
            config.index_type.to_lowercase()
        )
    });

    let def = match config.index_type.to_uppercase().as_str() {
        "VECTOR" => {
            // Distance metric + index type are parsed via the SAME helpers as the DDL
            // `CREATE VECTOR INDEX` path so dense / native-multivector / MUVERA behave
            // identically across both entry points (incl. the default ANN = IVF_PQ).
            let metric =
                uni_common::vector_index_opts::parse_vector_metric(config.metric.as_deref())
                    .map_err(|e| UniError::InvalidArgument {
                        arg: "metric".into(),
                        message: e.to_string(),
                    })?;

            // Parse embedding config from procedure options
            let embedding_config = config.embedding.as_ref().map(|emb| EmbeddingConfig {
                alias: emb.alias.clone(),
                source_properties: emb.source.clone(),
                batch_size: emb.batch_size,
                document_prefix: emb.document_prefix.clone(),
                query_prefix: emb.query_prefix.clone(),
            });

            let index_type = uni_common::vector_index_opts::build_vector_index_type(
                &uni_common::vector_index_opts::VectorIndexOpts {
                    type_name: config.algorithm.as_deref(),
                    partitions: config.partitions,
                    m: config.m,
                    ef_construction: config.ef_construction,
                    sub_vectors: config.sub_vectors,
                    num_bits: config.num_bits,
                    k_sim: config.k_sim,
                    reps: config.reps,
                    d_proj: config.d_proj,
                    seed: config.seed,
                    inner: config.inner.as_deref(),
                },
            );

            IndexDefinition::Vector(VectorIndexConfig {
                name: index_name,
                label: label.to_string(),
                property: prop_name.clone(),
                index_type,
                metric,
                embedding_config,
                metadata: Default::default(),
                default_refine_factor: None,
            })
        }
        "SCALAR" | "BTREE" => IndexDefinition::Scalar(ScalarIndexConfig {
            name: index_name,
            label: label.to_string(),
            properties: vec![prop_name.clone()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        }),
        "BITMAP" => IndexDefinition::Scalar(ScalarIndexConfig {
            name: index_name,
            label: label.to_string(),
            properties: vec![prop_name.clone()],
            index_type: ScalarIndexType::Bitmap,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        }),
        "LABEL_LIST" | "LABELLIST" => IndexDefinition::Scalar(ScalarIndexConfig {
            name: index_name,
            label: label.to_string(),
            properties: vec![prop_name.clone()],
            index_type: ScalarIndexType::LabelList,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        }),
        "INVERTED" => IndexDefinition::Inverted(uni_common::core::schema::InvertedIndexConfig {
            name: index_name,
            label: label.to_string(),
            property: prop_name.clone(),
            normalize: true,
            max_terms_per_doc: 10_000,
            metadata: Default::default(),
        }),
        "SPARSE" => {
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
            // Auto-embed config, same shape as the VECTOR arm.
            let embedding_config = config.embedding.as_ref().map(|emb| EmbeddingConfig {
                alias: emb.alias.clone(),
                source_properties: emb.source.clone(),
                batch_size: emb.batch_size,
                document_prefix: emb.document_prefix.clone(),
                query_prefix: emb.query_prefix.clone(),
            });
            IndexDefinition::Sparse(uni_common::core::schema::SparseVectorIndexConfig {
                name: index_name,
                label: label.to_string(),
                property: prop_name.clone(),
                dimensions,
                // `OPTIONS{type:'sparse', quantize:false}` stores lossless f32.
                quantize: config.quantize.unwrap_or(true),
                // `OPTIONS{type:'sparse', idf:true}` reweights query terms by
                // inverse document frequency (#120). Off unless asked for.
                idf_modifier: config.idf.unwrap_or(false),
                embedding_config,
                metadata: Default::default(),
            })
        }
        _ => {
            return Err(UniError::InvalidArgument {
                arg: "type".into(),
                message: format!("Unsupported index type: {}", config.index_type),
            }
            .into());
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
                    IndexDefinition::Inverted(cfg) => idx_mgr.create_inverted_index(cfg).await?,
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
