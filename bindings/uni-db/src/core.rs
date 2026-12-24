// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Shared async core functions used by both sync and async APIs.
//!
//! These are pure async Rust functions with no Python dependencies,
//! making them callable from both `block_on()` (sync) and
//! `future_into_py()` (async) contexts.

use ::uni_db::{Uni, Value, Vid};
use std::collections::HashMap;
use std::time::Duration;
use uni_common::UniError;
use uni_common::core::schema::{
    DataType, DistanceMetric, EmbeddingConfig, FullTextIndexConfig, IndexDefinition,
    InvertedIndexConfig, ScalarIndexConfig, ScalarIndexType, TokenizerConfig, VectorIndexConfig,
};

// Re-export types used by the sync and async API modules.
pub use ::uni_db::api::schema::EdgeTypeInfo as UniEdgeTypeInfo;
pub use ::uni_db::api::schema::LabelInfo as UniLabelInfo;
pub use ::uni_db::query_crate::QueryCursor;
pub use ::uni_db::{ExplainOutput, ProfileOutput, QueryResult, Row};

// ============================================================================
// Query Core
// ============================================================================

/// Execute a query with parameters and return result rows.
pub async fn query_core(
    db: &Uni,
    cypher: &str,
    params: HashMap<String, Value>,
) -> Result<QueryResult, UniError> {
    let session = db.session();
    let mut builder = session.query_with(cypher);
    for (k, v) in params {
        builder = builder.param(&k, v);
    }
    builder.fetch_all().await
}

/// Execute a query with parameters, timeout, and memory limit.
pub async fn query_builder_core(
    db: &Uni,
    cypher: &str,
    params: HashMap<String, Value>,
    timeout: Option<Duration>,
    max_memory: Option<usize>,
) -> Result<QueryResult, UniError> {
    let session = db.session();
    let mut builder = session.query_with(cypher);
    for (k, v) in params {
        builder = builder.param(&k, v);
    }
    if let Some(t) = timeout {
        builder = builder.timeout(t);
    }
    if let Some(m) = max_memory {
        builder = builder.max_memory(m);
    }
    builder.fetch_all().await
}

/// Open a streaming cursor for a query with parameters, timeout, and memory limit.
pub async fn query_cursor_core(
    db: &Uni,
    cypher: &str,
    params: HashMap<String, Value>,
    timeout: Option<Duration>,
    max_memory: Option<usize>,
) -> Result<QueryCursor, UniError> {
    let session = db.session();
    let mut builder = session.query_with(cypher);
    for (k, v) in params {
        builder = builder.param(&k, v);
    }
    if let Some(t) = timeout {
        builder = builder.timeout(t);
    }
    if let Some(m) = max_memory {
        builder = builder.max_memory(m);
    }
    builder.cursor().await
}

/// Execute a mutation query, returning affected row count.
pub async fn execute_core(db: &Uni, cypher: &str) -> Result<usize, UniError> {
    let session = db.session();
    let tx = session.tx().await?;
    let result = tx.execute(cypher).await?;
    let affected = result.affected_rows();
    tx.commit().await?;
    Ok(affected)
}

/// Execute a mutation query with parameters, returning affected row count.
pub async fn execute_with_params_core(
    db: &Uni,
    cypher: &str,
    params: HashMap<String, Value>,
) -> Result<usize, UniError> {
    let session = db.session();
    let tx = session.tx().await?;
    let mut builder = tx.execute_with(cypher);
    for (k, v) in params {
        builder = builder.param(&k, v);
    }
    let result = builder.run().await?;
    let affected = result.affected_rows();
    tx.commit().await?;
    Ok(affected)
}

/// Flush all uncommitted changes to persistent storage.
pub async fn flush_core(db: &Uni) -> Result<(), UniError> {
    db.flush().await
}

// ============================================================================
// Schema Core — Pending Types
// ============================================================================

#[derive(Clone)]
pub(crate) struct PendingLabel {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Clone)]
pub(crate) struct PendingEdgeType {
    pub name: String,
    pub from: Vec<String>,
    pub to: Vec<String>,
    pub description: Option<String>,
}

/// A UNIQUE constraint staged by `LabelBuilder.unique` /
/// `EdgeTypeBuilder.unique`.
#[derive(Clone)]
pub(crate) struct PendingUnique {
    pub target: uni_common::core::schema::ConstraintTarget,
    pub properties: Vec<String>,
}

/// The property list a Python `unique(...)` call names: one name or a
/// sequence of names, at least one.
pub(crate) fn unique_properties(
    properties: &pyo3::Bound<'_, pyo3::PyAny>,
) -> pyo3::PyResult<Vec<String>> {
    use pyo3::types::PyAnyMethods;
    let names: Vec<String> = match properties.extract::<String>() {
        Ok(one) => vec![one],
        Err(_) => properties.extract::<Vec<String>>().map_err(|_| {
            pyo3::exceptions::PyTypeError::new_err(
                "unique() takes a property name or a list of property names",
            )
        })?,
    };
    if names.is_empty() {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "unique() needs at least one property name",
        ));
    }
    Ok(names)
}

#[derive(Clone)]
pub(crate) struct PendingProperty {
    pub label_or_type: String,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub description: Option<String>,
}

// ============================================================================
// Schema Core
// ============================================================================

/// Check if a label exists.
pub async fn label_exists_core(db: &Uni, name: &str) -> Result<bool, UniError> {
    db.label_exists(name).await
}

/// Check if an edge type exists.
pub async fn edge_type_exists_core(db: &Uni, name: &str) -> Result<bool, UniError> {
    db.edge_type_exists(name).await
}

/// List all label names.
pub async fn list_labels_core(db: &Uni) -> Result<Vec<String>, UniError> {
    db.list_labels().await
}

/// List all edge type names.
pub async fn list_edge_types_core(db: &Uni) -> Result<Vec<String>, UniError> {
    db.list_edge_types().await
}

/// Get detailed information about a label.
pub async fn get_label_info_core(db: &Uni, name: &str) -> Result<Option<UniLabelInfo>, UniError> {
    db.get_label_info(name).await
}

/// Get detailed information about an edge type.
pub async fn get_edge_type_info_core(
    db: &Uni,
    name: &str,
) -> Result<Option<UniEdgeTypeInfo>, UniError> {
    db.get_edge_type_info(name).await
}

/// Load schema from a JSON file.
pub async fn load_schema_core(db: &Uni, path: &str) -> Result<(), UniError> {
    db.load_schema(path).await
}

/// Save schema to a JSON file.
pub async fn save_schema_core(db: &Uni, path: &str) -> Result<(), UniError> {
    db.save_schema(path).await
}

/// Apply pending schema changes.
///
/// This is additive/idempotent: labels and edge types that already exist are
/// silently skipped so that the schema builder can be used to add properties
/// or indexes to existing schema elements.
pub(crate) async fn apply_schema_core(
    db: &Uni,
    pending_labels: &[PendingLabel],
    pending_edge_types: &[PendingEdgeType],
    pending_properties: &[PendingProperty],
    pending_indexes: &[IndexDefinition],
    pending_constraints: &[PendingUnique],
) -> Result<(), UniError> {
    use ::uni_db::api::schema::SchemaChange;

    let mut changes = Vec::new();

    for label in pending_labels {
        changes.push(SchemaChange::AddLabel {
            name: label.name.clone(),
            description: label.description.clone(),
        });
    }

    for et in pending_edge_types {
        changes.push(SchemaChange::AddEdgeType {
            name: et.name.clone(),
            from_labels: et.from.clone(),
            to_labels: et.to.clone(),
            description: et.description.clone(),
        });
    }

    for prop in pending_properties {
        changes.push(SchemaChange::AddProperty {
            label_or_type: prop.label_or_type.clone(),
            name: prop.name.clone(),
            data_type: prop.data_type.clone(),
            nullable: prop.nullable,
            description: prop.description.clone(),
        });
    }

    for idx in pending_indexes {
        changes.push(SchemaChange::AddIndex(idx.clone()));
    }

    for unique in pending_constraints {
        changes.push(SchemaChange::AddUniqueConstraint {
            target: unique.target.clone(),
            properties: unique.properties.clone(),
        });
    }

    db.schema().with_changes(changes).apply().await
}

// ============================================================================
// Index Core
// ============================================================================

// ============================================================================
// Bulk Loading Core
// ============================================================================

/// Bulk insert vertices.
pub async fn bulk_insert_vertices_core(
    db: &Uni,
    label: &str,
    rust_props: Vec<HashMap<String, serde_json::Value>>,
) -> Result<Vec<Vid>, UniError> {
    let uni_props: Vec<uni_common::Properties> = rust_props
        .into_iter()
        .map(|m| m.into_iter().map(|(k, v)| (k, v.into())).collect())
        .collect();
    let session = db.session();
    let tx = session.tx().await?;
    let vids = tx.bulk_insert_vertices(label, uni_props).await?;
    tx.commit().await?;
    Ok(vids)
}

/// Bulk insert edges.
pub async fn bulk_insert_edges_core(
    db: &Uni,
    edge_type: &str,
    edges: Vec<(Vid, Vid, HashMap<String, serde_json::Value>)>,
) -> Result<(), UniError> {
    let uni_edges: Vec<(Vid, Vid, uni_common::Properties)> = edges
        .into_iter()
        .map(|(s, d, m)| (s, d, m.into_iter().map(|(k, v)| (k, v.into())).collect()))
        .collect();
    let session = db.session();
    let tx = session.tx().await?;
    tx.bulk_insert_edges(edge_type, uni_edges).await?;
    tx.commit().await?;
    Ok(())
}

// ============================================================================
// Xervo Core
// ============================================================================

/// Embed texts using a configured Xervo model alias.
pub async fn xervo_embed_core(
    db: &Uni,
    alias: &str,
    texts: Vec<String>,
) -> Result<Vec<Vec<f32>>, UniError> {
    let xervo = db.xervo();
    let text_refs: Vec<&str> = texts.iter().map(|s| s.as_str()).collect();
    xervo.embed(alias, &text_refs).await
}

/// Generate text using structured messages via a configured Xervo model alias.
pub async fn xervo_generate_core(
    db: &Uni,
    alias: &str,
    messages: Vec<(String, String)>,
    max_tokens: Option<usize>,
    temperature: Option<f32>,
    top_p: Option<f32>,
) -> Result<::uni_db::api::xervo::GenerationResult, UniError> {
    use ::uni_db::api::xervo::{GenerationOptions, Message};
    let xervo = db.xervo();
    // Map each role explicitly and reject anything unrecognized. Silently
    // coercing an unknown role (a typo, or an unsupported role like "tool") to
    // `user` would misattribute the turn and corrupt the conversation.
    let rust_messages: Vec<Message> = messages
        .into_iter()
        .map(|(role, content)| match role.as_str() {
            "user" => Ok(Message::user(content)),
            "assistant" => Ok(Message::assistant(content)),
            "system" => Ok(Message::system(content)),
            _ => Err(UniError::InvalidArgument {
                arg: "role".to_string(),
                message: format!(
                    "unknown message role '{role}'; expected 'user', 'assistant', or 'system'"
                ),
            }),
        })
        .collect::<Result<Vec<Message>, UniError>>()?;
    let opts = GenerationOptions {
        max_tokens,
        temperature,
        top_p,
        width: None,
        height: None,
    };
    xervo.generate(alias, &rust_messages, opts).await
}

/// Parse NLP extraction arguments with the same rules as `uni.nlp.*`.
fn nlp_extract_args(
    input: &Value,
    options: &Value,
    kind: ::uni_db::api::xervo::ExtractKind,
) -> Result<
    (
        ::uni_db::api::xervo::NlpInput,
        ::uni_db::api::xervo::ExtractOptions,
    ),
    UniError,
> {
    use ::uni_db::api::xervo::{ExtractOptions, NlpInput};
    let invalid = |arg: &str, err: &dyn std::fmt::Display| UniError::InvalidArgument {
        arg: arg.to_string(),
        message: err.to_string(),
    };
    let input = NlpInput::from_value(input).map_err(|e| invalid("input", &e))?;
    let options = ExtractOptions::from_value(options, kind).map_err(|e| invalid("options", &e))?;
    Ok((input, options))
}

/// Extract facts from text with a kniv v7 model (`uni.nlp.extract` rows).
pub async fn xervo_extract_facts_core(
    db: &Uni,
    input: Value,
    options: Value,
) -> Result<Vec<::uni_db::api::xervo::ExtractedFact>, UniError> {
    let (input, options) =
        nlp_extract_args(&input, &options, ::uni_db::api::xervo::ExtractKind::Facts)?;
    db.xervo().extract_facts(&input, &options).await
}

/// Extract entities from text with a kniv v7 model (`uni.nlp.entities` rows).
pub async fn xervo_extract_entities_core(
    db: &Uni,
    input: Value,
    options: Value,
) -> Result<Vec<::uni_db::api::xervo::ExtractedEntity>, UniError> {
    let (input, options) = nlp_extract_args(
        &input,
        &options,
        ::uni_db::api::xervo::ExtractKind::Entities,
    )?;
    db.xervo().extract_entities(&input, &options).await
}

/// Parse NLP analysis arguments with the same rules as `uni.nlp.words` /
/// `uni.nlp.sentences`.
fn nlp_analyze_args(
    input: &Value,
    options: &Value,
) -> Result<
    (
        ::uni_db::api::xervo::NlpInput,
        ::uni_db::api::xervo::AnalyzeOptions,
    ),
    UniError,
> {
    use ::uni_db::api::xervo::{AnalyzeOptions, NlpInput};
    let invalid = |arg: &str, err: &dyn std::fmt::Display| UniError::InvalidArgument {
        arg: arg.to_string(),
        message: err.to_string(),
    };
    let input = NlpInput::from_value(input).map_err(|e| invalid("input", &e))?;
    let options = AnalyzeOptions::from_value(options).map_err(|e| invalid("options", &e))?;
    Ok((input, options))
}

/// Analyse text word by word with a kniv v7 model (`uni.nlp.words` rows).
pub async fn xervo_analyze_words_core(
    db: &Uni,
    input: Value,
    options: Value,
) -> Result<Vec<::uni_db::api::xervo::AnalyzedWord>, UniError> {
    let (input, options) = nlp_analyze_args(&input, &options)?;
    db.xervo().analyze_words(&input, &options).await
}

/// Analyse text sentence by sentence with a kniv v7 model (`uni.nlp.sentences`
/// rows).
pub async fn xervo_analyze_sentences_core(
    db: &Uni,
    input: Value,
    options: Value,
) -> Result<Vec<::uni_db::api::xervo::AnalyzedSentence>, UniError> {
    let (input, options) = nlp_analyze_args(&input, &options)?;
    db.xervo().analyze_sentences(&input, &options).await
}

/// Pre-load and cache specific Xervo model aliases.
pub async fn xervo_prefetch_core(db: &Uni, aliases: Vec<String>) -> Result<(), UniError> {
    let xervo = db.xervo();
    let alias_refs: Vec<&str> = aliases.iter().map(|s| s.as_str()).collect();
    xervo.prefetch(&alias_refs).await
}

/// Pre-load and cache every model in the Xervo catalog.
pub async fn xervo_prefetch_all_core(db: &Uni) -> Result<(), UniError> {
    db.xervo().prefetch_all().await
}

// ============================================================================
// Snapshot Core
// ============================================================================

/// Create a point-in-time snapshot of the database.
pub async fn create_snapshot_core(db: &Uni, name: &str) -> Result<String, UniError> {
    db.create_snapshot(name).await
}

/// List all available snapshots.
pub async fn list_snapshots_core(
    db: &Uni,
) -> Result<Vec<uni_common::core::snapshot::SnapshotManifest>, UniError> {
    db.list_snapshots().await
}

/// Restore the database to a specific snapshot.
pub async fn restore_snapshot_core(db: &Uni, snapshot_id: &str) -> Result<(), UniError> {
    db.restore_snapshot(snapshot_id).await
}

/// Delete a snapshot and release the versions it pins.
pub async fn delete_snapshot_core(db: &Uni, snapshot_id: &str) -> Result<(), UniError> {
    db.delete_snapshot(snapshot_id).await
}

// ============================================================================
// Compaction Core
// ============================================================================

/// Compact a label or edge type's storage files.
pub async fn compact_core(
    db: &Uni,
    name: &str,
) -> Result<crate::types::PyCompactionStats, UniError> {
    let stats = db.compaction().compact(name).await?;
    Ok(crate::types::PyCompactionStats {
        tables_optimized: stats.tables_optimized,
        fragments_removed: stats.fragments_removed,
        fragments_added: stats.fragments_added,
        files_removed: stats.files_removed,
        files_added: stats.files_added,
        bytes_reclaimed: stats.bytes_reclaimed,
        duration_secs: stats.duration.as_secs_f64(),
        semantic_passes: stats.semantic_passes,
        crdt_merges: stats.crdt_merges,
    })
}

/// Wait for any ongoing compaction to complete.
pub async fn wait_for_compaction_core(db: &Uni) -> Result<(), UniError> {
    db.compaction().wait().await
}

// ============================================================================
// Index Admin Core
// ============================================================================

/// Get status of background index rebuild tasks.
pub async fn index_rebuild_status_core(
    db: &Uni,
) -> Result<Vec<uni_store::storage::IndexRebuildTask>, UniError> {
    db.indexes().rebuild_status().await
}

/// Retry failed index rebuild tasks.
pub async fn retry_index_rebuilds_core(db: &Uni) -> Result<Vec<String>, UniError> {
    db.indexes().retry_failed().await
}

/// Force rebuild indexes for a label (background = true runs in background).
pub async fn rebuild_indexes_core(
    db: &Uni,
    label: &str,
    background: bool,
) -> Result<Option<String>, UniError> {
    db.indexes().rebuild(label, background).await
}

/// List all indexes defined on a specific label.
pub fn list_indexes_core(db: &Uni, label: &str) -> Vec<uni_common::core::schema::IndexDefinition> {
    db.indexes().list(Some(label))
}

/// List all indexes in the database.
pub fn list_all_indexes_core(db: &Uni) -> Vec<uni_common::core::schema::IndexDefinition> {
    db.indexes().list(None)
}

// ============================================================================
// Locy Core
// ============================================================================

/// Evaluate a Locy program with default configuration.
pub async fn locy_evaluate_core(
    db: &Uni,
    program: &str,
) -> Result<::uni_db::locy::LocyResult, UniError> {
    db.session().locy(program).await
}

/// Evaluate a Locy program with custom configuration.
pub async fn locy_evaluate_with_config_core(
    db: &Uni,
    program: &str,
    config: ::uni_db::locy::LocyConfig,
) -> Result<::uni_db::locy::LocyResult, UniError> {
    db.session()
        .locy_with(program)
        .with_config(config)
        .run()
        .await
}

/// Compile a Locy program without executing it.
pub fn locy_compile_only_core(
    db: &Uni,
    program: &str,
) -> Result<::uni_locy::CompiledProgram, UniError> {
    db.session().compile_locy(program)
}

// ============================================================================
// Database Builder Core
// ============================================================================

/// Mode for opening database.
#[derive(Debug, Clone, Copy)]
pub enum OpenMode {
    Open,
    OpenExisting,
    Create,
    Temporary,
}

/// `path` with `.` components and trailing separators removed, for comparing
/// two spellings of one directory without touching the filesystem.
fn lexical_path(path: &str) -> std::path::PathBuf {
    std::path::Path::new(path)
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir))
        .collect()
}

/// Storage options whose `Debug` prints keys only: values may be secrets.
#[derive(Clone, Default)]
pub(crate) struct RedactedOptions(pub(crate) std::collections::BTreeMap<String, String>);

impl std::fmt::Debug for RedactedOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}

/// Build and open a Uni database.
#[allow(clippy::too_many_arguments)]
pub async fn build_database_core(
    uri: &str,
    mode: OpenMode,
    hybrid_local: Option<&str>,
    hybrid_remote: Option<&str>,
    cache_size: Option<usize>,
    parallelism: Option<usize>,
    schema_file: Option<&str>,
    xervo_catalog_json: Option<&str>,
    xervo_catalog_file: Option<&str>,
    cloud_config: Option<uni_common::CloudStorageConfig>,
    uni_config: Option<uni_common::UniConfig>,
    read_only: bool,
    write_lease: Option<::uni_db::api::multi_agent::WriteLease>,
    skip_invalid_locy_rules: bool,
    set_aside_stale_wal: bool,
    xervo_runtime: Option<std::sync::Arc<::uni_db::ModelRuntime>>,
    storage_options: std::collections::BTreeMap<String, String>,
) -> Result<Uni, UniError> {
    let mut builder = match mode {
        OpenMode::Open => Uni::open(uri),
        OpenMode::OpenExisting => Uni::open_existing(uri),
        OpenMode::Create => Uni::create(uri),
        OpenMode::Temporary => Uni::temporary(),
    };

    // Apply uni_config first so cache_size/parallelism overrides below take effect
    let mut config = uni_config.unwrap_or_default();

    if let Some(size) = cache_size {
        config.cache_size = size;
    }

    if let Some(n) = parallelism {
        config.parallelism = n;
    }

    builder = builder.config(config);

    if let Some(path) = schema_file {
        builder = builder.schema_file(path);
    }

    // The three Xervo sources are mutually exclusive by construction: each
    // Python setter clears the other two, so at most one is ever `Some` and
    // this branch never has to arbitrate a precedence the caller can't see.
    if let Some(runtime) = xervo_runtime {
        builder = builder.xervo_runtime(runtime);
    } else if let Some(json) = xervo_catalog_json {
        let catalog = ::uni_db::xervo_catalog_from_str(json)
            .map_err(|e| UniError::Internal(anyhow::anyhow!(e.to_string())))?;
        builder = builder.xervo_catalog(catalog);
    } else if let Some(path) = xervo_catalog_file {
        let catalog = ::uni_db::xervo_catalog_from_file(path)
            .map_err(|e| UniError::Internal(anyhow::anyhow!(e.to_string())))?;
        builder = builder.xervo_catalog(catalog);
    }

    if let Some(remote) = hybrid_remote {
        // The WAL and ID allocator go in the directory the builder was opened
        // at; a different `local_path` would silently be ignored.
        if let Some(local) = hybrid_local
            && lexical_path(local) != lexical_path(uri)
        {
            return Err(UniError::Internal(anyhow::anyhow!(
                "hybrid(local_path={local:?}, ...) must name the directory the builder was \
                 opened at ({uri:?}): that directory holds the WAL and ID allocator"
            )));
        }
        builder = builder.hybrid(remote);
    }
    // Honored for a remote-only store (`open("s3://...")`) as well as for the
    // remote half of a hybrid store.
    if let Some(cc) = cloud_config {
        builder = builder.cloud_storage(cc);
    }
    if !storage_options.is_empty() {
        builder = builder.storage_options(storage_options);
    }

    if read_only {
        builder = builder.read_only();
    }

    if skip_invalid_locy_rules {
        builder = builder.skip_invalid_locy_rules(true);
    }

    if set_aside_stale_wal {
        builder = builder.set_aside_stale_wal();
    }

    if let Some(wl) = write_lease {
        builder = builder.write_lease(wl);
    }

    builder.build().await
}

// ============================================================================
// Helpers
// ============================================================================

/// Every `CrdtType`, for the `crdt:` spelling.
///
/// Not compiler-checked — `CrdtType` could grow a variant without this noticing
/// — so `data_type_specs_round_trip` walks the same list and would fail on a
/// spec this cannot parse back.
const CRDT_TYPES: &[uni_common::CrdtType] = &[
    uni_common::CrdtType::GCounter,
    uni_common::CrdtType::GSet,
    uni_common::CrdtType::ORSet,
    uni_common::CrdtType::LWWRegister,
    uni_common::CrdtType::LWWMap,
    uni_common::CrdtType::Rga,
    uni_common::CrdtType::VectorClock,
    uni_common::CrdtType::VCRegister,
];

/// Parse a data type string into a DataType enum.
///
/// The inverse of [`uni_common::DataType::type_spec`]; the two are pinned
/// together by `data_type_specs_round_trip`.
///
/// # Errors
///
/// Why `data_type` names no type.
pub fn parse_data_type(data_type: &str) -> Result<DataType, String> {
    uni_common::core::schema::check_type_nesting(data_type).map_err(|e| e.to_string())?;
    // Checked before `vector:` — `sparse_vector:N` does not start with `vector:`,
    // but ordering it first keeps the learned-sparse case unambiguous.
    // `binary_vector:` and `sparse_vector:` are both checked before `vector:`:
    // neither starts with it, but keeping the three together makes the ordering
    // obvious to the next reader.
    if let Some(dims_str) = data_type.strip_prefix("binary_vector:") {
        let dims = dims_str.parse::<usize>().map_err(|_| {
            "Invalid dimensions for binary_vector type, e.g., 'binary_vector:64'".to_string()
        })?;
        Ok(DataType::BinaryVector { dimensions: dims })
    } else if let Some(kind) = data_type.strip_prefix("point:") {
        match kind {
            "geographic" => Ok(DataType::Point(
                uni_common::core::schema::PointType::Geographic,
            )),
            "cartesian2d" => Ok(DataType::Point(
                uni_common::core::schema::PointType::Cartesian2D,
            )),
            "cartesian3d" => Ok(DataType::Point(
                uni_common::core::schema::PointType::Cartesian3D,
            )),
            other => Err(format!(
                "Unknown point type '{other}', expected geographic, cartesian2d or cartesian3d"
            )),
        }
    } else if let Some(name) = data_type.strip_prefix("crdt:") {
        // Matched against `CrdtType::type_name`, case-insensitively, so
        // `crdt:GCounter` and `crdt:gcounter` both work.
        CRDT_TYPES
            .iter()
            .find(|ct| ct.type_name().eq_ignore_ascii_case(name))
            .map(|ct| DataType::Crdt(ct.clone()))
            .ok_or_else(|| format!("Unknown CRDT type '{name}'"))
    } else if let Some(dims_str) = data_type.strip_prefix("sparse_vector:") {
        let dims = dims_str.parse::<usize>().map_err(|_| {
            "Invalid dimensions for sparse_vector type, e.g., 'sparse_vector:30522'".to_string()
        })?;
        Ok(DataType::SparseVector { dimensions: dims })
    } else if data_type.starts_with("vector:") {
        let dims = data_type
            .split(':')
            .nth(1)
            .ok_or_else(|| "Vector type must specify dimensions, e.g., 'vector:128'".to_string())?
            .parse::<usize>()
            .map_err(|_| "Invalid dimensions for vector type".to_string())?;
        Ok(DataType::Vector { dimensions: dims })
    } else if let Some(elem_type) = data_type.strip_prefix("list:") {
        // Keep the FULL remainder (not `split(':').nth(1)`, which drops trailing
        // segments) so nested element types like `list:vector:128` recurse
        // correctly into `parse_data_type("vector:128")`.
        if elem_type.is_empty() {
            return Err("List type must specify element type, e.g., 'list:string'".to_string());
        }
        let inner = parse_data_type(elem_type)?;
        Ok(DataType::List(Box::new(inner)))
    } else if let Some(rest) = data_type.strip_prefix("map:") {
        // `map:KEY:VALUE` — KEY is always a scalar STRING (no `:`), so split on the FIRST
        // `:` and recurse on the FULL VALUE remainder so nested values parse, e.g.
        // `map:string:list:int64`, `map:string:vector:8`, `map:string:map:string:int64`.
        let (key_str, value_str) = rest.split_once(':').ok_or_else(|| {
            "Map type must be 'map:KEY:VALUE', e.g., 'map:string:float64'".to_string()
        })?;
        if key_str.is_empty() || value_str.is_empty() {
            return Err(
                "Map type must specify both key and value, e.g., 'map:string:int64'".to_string(),
            );
        }
        let key_type = parse_data_type(key_str)?;
        if !matches!(key_type, DataType::String) {
            return Err(format!("MAP key type must be STRING, got: {key_str}"));
        }
        let value_type = parse_data_type(value_str)?;
        Ok(DataType::Map(Box::new(key_type), Box::new(value_type)))
    } else {
        match data_type.to_lowercase().as_str() {
            "string" => Ok(DataType::String),
            "int32" => Ok(DataType::Int32),
            "int64" | "int" => Ok(DataType::Int64),
            "float32" => Ok(DataType::Float32),
            "float64" | "float" => Ok(DataType::Float64),
            "bool" => Ok(DataType::Bool),
            "datetime" | "timestamp" => Ok(DataType::DateTime),
            "date" => Ok(DataType::Date),
            "time" => Ok(DataType::Time),
            "duration" => Ok(DataType::Duration),
            "json" => Ok(DataType::CypherValue),
            "btic" => Ok(DataType::Btic),
            "bytes" => Ok(DataType::Bytes),
            _ => Err(format!("Unknown data type: {}", data_type)),
        }
    }
}

/// Create an index definition from parameters.
pub fn create_index_definition(
    label: &str,
    property: &str,
    index_type: &str,
) -> Result<IndexDefinition, String> {
    // The scalar index kinds differ only by their `ScalarIndexType`; build the
    // shared config once and select the kind.
    let scalar_index = |index_type: ScalarIndexType| {
        IndexDefinition::Scalar(ScalarIndexConfig {
            name: format!("idx_{}_{}", label, property),
            label: label.to_string(),
            properties: vec![property.to_string()],
            index_type,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        })
    };

    match index_type.to_lowercase().as_str() {
        "btree" | "scalar" => Ok(scalar_index(ScalarIndexType::BTree)),
        "hash" => Ok(scalar_index(ScalarIndexType::Hash)),
        "bitmap" => Ok(scalar_index(ScalarIndexType::Bitmap)),
        "label_list" | "labellist" => Ok(scalar_index(ScalarIndexType::LabelList)),
        // No options here, so use the canonical defaults from the shared parser (IVF_PQ /
        // Cosine) — identical to the DDL, procedure, and config-map paths.
        "vector" => Ok(IndexDefinition::Vector(VectorIndexConfig {
            name: format!("idx_{}_{}_vec", label, property),
            label: label.to_string(),
            property: property.to_string(),
            index_type: uni_common::vector_index_opts::build_vector_index_type(
                &uni_common::vector_index_opts::VectorIndexOpts::default(),
            )
            .map_err(|e| e.to_string())?,
            metric: uni_common::vector_index_opts::parse_vector_metric(None)
                .unwrap_or(DistanceMetric::Cosine),
            embedding_config: None,
            metadata: Default::default(),
            // `None` defers to the dimension-aware default, matching the DDL,
            // procedure and config-map paths this arm exists to mirror.
            default_refine_factor: None,
        })),
        "inverted" => Ok(IndexDefinition::Inverted(InvertedIndexConfig {
            name: format!("idx_{}_{}_inv", label, property),
            label: label.to_string(),
            property: property.to_string(),
            normalize: true,
            max_terms_per_doc: 1024,
            metadata: Default::default(),
        })),
        "fulltext" => Ok(IndexDefinition::FullText(FullTextIndexConfig {
            name: format!("idx_{}_{}_ft", label, property),
            label: label.to_string(),
            properties: vec![property.to_string()],
            tokenizer: TokenizerConfig::Standard,
            with_positions: true,
            metadata: Default::default(),
        })),
        _ => Err(format!("Unknown index type: {}", index_type)),
    }
}

/// Keys accepted inside a vector index's `"embedding"` config.
const EMBEDDING_CONFIG_KEYS: &[&str] = &[
    "alias",
    "source_properties",
    "source",
    "batch_size",
    "document_prefix",
    "query_prefix",
];

/// Parse a vector index's `"embedding"` (auto-embed) config.
///
/// Mirrors the Cypher DDL parser (`CREATE VECTOR INDEX … OPTIONS {embedding: …}`
/// in uni-query's planner) so the two surfaces accept the same configs: `alias`
/// and a non-empty source list are required, and `batch_size` defaults to 32.
/// The source list is `source_properties` (the Rust field name), with `source`
/// — the Cypher spelling — accepted too.
///
/// Every malformed config is an error. This used to be an `Option` chain, so a
/// config with `"source"` (the key Cypher uses) or any other mistake was dropped
/// without a word: the index was created without auto-embedding, and the first
/// insert failed with "Property 'embedding' cannot be null" — an error that
/// never mentions the config.
fn parse_embedding_config(value: &serde_json::Value) -> Result<EmbeddingConfig, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "vector index 'embedding' config must be a dict".to_string())?;

    if let Some(unknown) = obj
        .keys()
        .find(|k| !EMBEDDING_CONFIG_KEYS.contains(&k.as_str()))
    {
        return Err(format!(
            "unknown key '{unknown}' in vector index 'embedding' config; accepted keys are: {}",
            EMBEDDING_CONFIG_KEYS.join(", ")
        ));
    }

    let alias = obj
        .get("alias")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            "vector index 'embedding' config requires 'alias', a Xervo catalog alias \
             such as 'embed/default'"
                .to_string()
        })?
        .to_string();

    let source_key = match (
        obj.contains_key("source_properties"),
        obj.contains_key("source"),
    ) {
        (true, true) => {
            return Err(
                "vector index 'embedding' config has both 'source_properties' and \
                        'source'; they are the same setting, give one"
                    .to_string(),
            );
        }
        (true, false) => "source_properties",
        (false, true) => "source",
        (false, false) => {
            return Err(
                "vector index 'embedding' config requires 'source_properties' \
                        (or 'source'): the list of text properties to embed"
                    .to_string(),
            );
        }
    };
    let source_properties = obj[source_key]
        .as_array()
        .ok_or_else(|| format!("embedding '{source_key}' must be a list of property names"))?
        .iter()
        .map(|v| {
            v.as_str().map(str::to_string).ok_or_else(|| {
                format!("embedding '{source_key}' must contain only property names (strings)")
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if source_properties.is_empty() {
        return Err(format!(
            "embedding '{source_key}' must name at least one property"
        ));
    }

    let batch_size = match obj.get("batch_size") {
        None => 32,
        Some(v) => v
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(|| "embedding 'batch_size' must be a positive integer".to_string())?
            as usize,
    };

    let prefix = |key: &str| -> Result<Option<String>, String> {
        obj.get(key)
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| format!("embedding '{key}' must be a string"))
            })
            .transpose()
    };

    Ok(EmbeddingConfig {
        alias,
        source_properties,
        batch_size,
        document_prefix: prefix("document_prefix")?,
        query_prefix: prefix("query_prefix")?,
    })
}

/// Create an index definition from a rich configuration dict.
///
/// The config dict must have a `"type"` key. Supported types:
/// - `"vector"`: optional `algorithm` (`flat`, `ivf_flat`, `ivf_pq` (default),
///   `ivf_sq`, `ivf_rq`, `hnsw` / `hnsw_sq`, `hnsw_flat`, `hnsw_pq`, `muvera`),
///   `metric` (`cosine` (default), `l2`, `dot`, `l1`, `hamming`, `jaccard`), the
///   algorithm's own parameters (`partitions`, `m`, `ef_construction`,
///   `sub_vectors`, `num_bits` (alias `bits_per_subvector`)), and `embedding`
///   (auto-embed: see [`parse_embedding_config`]). For `algorithm: "muvera"`
///   (ColBERT/MaxSim FDE over a multi-vector column): also `k_sim`, `reps`,
///   `d_proj`, `seed`, `inner`. The options are read by the same parser as the
///   Cypher `CREATE VECTOR INDEX … OPTIONS` and `uni.schema.createIndex`. The
///   MUVERA defaults (`k_sim=4, reps=20, d_proj=16`) are starting points, not
///   corpus-validated; tune per corpus.
/// - `"fulltext"`: optional `tokenizer` (`standard` (default), `whitespace`,
///   `ngram`, `custom`), `ngram_min` / `ngram_max` (ngram only; default 3 and
///   `max(ngram_min, 3)`), `custom_name` (custom only), `with_positions`. A
///   tokenizer name builds the same index as Cypher's
///   `OPTIONS {tokenizer: ...}` with no other option.
/// - `"sparse"`: optional `dimensions`, `quantize` (default true), `idf`.
/// - `"btree"`, `"scalar"`, `"hash"`, `"bitmap"`, `"label_list"`,
///   `"inverted"`: no other key.
///
/// # Errors
///
/// Every key the chosen type does not read is refused, naming the key and
/// listing the accepted ones, as is an unknown value (`algorithm: "hsnw"`,
/// `tokenizer: "standrad"`) or a value of the wrong type. They used to be
/// dropped: an unknown algorithm built an IVF_PQ index, an unknown tokenizer a
/// standard one.
pub fn create_index_definition_from_config(
    label: &str,
    property: &str,
    config: &HashMap<String, serde_json::Value>,
) -> Result<IndexDefinition, String> {
    let config = normalize_index_config_aliases(config)?;
    let mut opts = uni_common::options::OptionMap::from_json_map("index config", config.iter())
        .map_err(|e| e.to_string())?;
    let def =
        index_definition_from_options(label, property, &mut opts).map_err(|e| e.to_string())?;
    opts.finish().map_err(|e| e.to_string())?;
    Ok(def)
}

/// `config` with the Python-only spelling `bits_per_subvector` renamed to
/// `num_bits`, the name the shared vector parser reads.
fn normalize_index_config_aliases(
    config: &HashMap<String, serde_json::Value>,
) -> Result<std::borrow::Cow<'_, HashMap<String, serde_json::Value>>, String> {
    let Some(bits) = config.get("bits_per_subvector") else {
        return Ok(std::borrow::Cow::Borrowed(config));
    };
    if config.contains_key("num_bits") {
        return Err(
            "index config has both 'num_bits' and 'bits_per_subvector'; they are \
                    the same setting, give one"
                .to_string(),
        );
    }
    let mut renamed = config.clone();
    renamed.remove("bits_per_subvector");
    renamed.insert("num_bits".to_string(), bits.clone());
    Ok(std::borrow::Cow::Owned(renamed))
}

/// The index `opts` describe on `label.property`; the caller checks with
/// `finish()` that every key was read.
fn index_definition_from_options(
    label: &str,
    property: &str,
    opts: &mut uni_common::options::OptionMap<'_>,
) -> Result<IndexDefinition, uni_common::options::OptionError> {
    use uni_common::vector_index_opts::{take_vector_index_type, take_vector_metric};
    let idx_type: String = opts.require("type")?;
    let lowered = idx_type.to_lowercase();
    opts.set_mode(format!("type '{lowered}'"));
    let def = match lowered.as_str() {
        "btree" | "scalar" | "hash" | "bitmap" | "label_list" | "labellist" | "inverted" => {
            create_index_definition(label, property, &lowered)
                .map_err(|e| opts.invalid("type", e))?
        }
        "vector" => {
            let index_type = take_vector_index_type(opts, "algorithm")?;
            let metric = take_vector_metric(opts)?;
            let embedding_config = match opts.take_value("embedding") {
                None => None,
                Some(v) => {
                    let json: serde_json::Value = v.into_owned().into();
                    Some(parse_embedding_config(&json).map_err(|e| opts.invalid("embedding", e))?)
                }
            };
            IndexDefinition::Vector(VectorIndexConfig {
                name: format!("idx_{}_{}_vec", label, property),
                label: label.to_string(),
                property: property.to_string(),
                index_type,
                metric,
                embedding_config,
                metadata: Default::default(),
                default_refine_factor: None,
            })
        }
        "fulltext" => {
            let tokenizer_name = opts
                .take::<String>("tokenizer")?
                .map_or_else(|| "standard".to_string(), |t| t.to_lowercase());
            let tokenizer = match tokenizer_name.as_str() {
                "standard" => TokenizerConfig::Standard,
                "whitespace" => TokenizerConfig::Whitespace,
                "ngram" => {
                    // The same defaults as Cypher's `OPTIONS {tokenizer: 'ngram'}`
                    // (and the storage default): 3-grams, a lone `ngram_min`
                    // above 3 widening `ngram_max` to it.
                    let min = opts.take_in::<u8, _>("ngram_min", 1..)?.unwrap_or(3);
                    let max = opts
                        .take_in::<u8, _>("ngram_max", 1..)?
                        .unwrap_or_else(|| min.max(3));
                    if min > max {
                        return Err(opts.invalid(
                            "ngram_min",
                            format!("({min}) must not exceed ngram_max ({max})"),
                        ));
                    }
                    TokenizerConfig::Ngram { min, max }
                }
                "custom" => TokenizerConfig::Custom {
                    name: opts.take_or("custom_name", "default".to_string())?,
                },
                other => {
                    return Err(opts.invalid(
                        "tokenizer",
                        format!(
                            "must be one of 'standard', 'whitespace', 'ngram', 'custom', got '{other}'"
                        ),
                    ));
                }
            };
            opts.note_other_mode_key("ngram_min", "tokenizer 'ngram'");
            opts.note_other_mode_key("ngram_max", "tokenizer 'ngram'");
            opts.note_other_mode_key("custom_name", "tokenizer 'custom'");
            IndexDefinition::FullText(FullTextIndexConfig {
                name: format!("idx_{}_{}_ft", label, property),
                label: label.to_string(),
                properties: vec![property.to_string()],
                tokenizer,
                with_positions: opts.take_or("with_positions", true)?,
                metadata: Default::default(),
            })
        }
        "sparse" => {
            // Vocabulary size is metadata (the engine reads term ids from the
            // data, not this bound); callers that know it — e.g. the OGM, which
            // has the declared `sparse_vector:N` column — pass it through.
            let dimensions = opts.take_or::<usize>("dimensions", 0)?;
            IndexDefinition::Sparse(uni_common::core::schema::SparseVectorIndexConfig {
                name: format!("idx_{}_{}_sparse", label, property),
                label: label.to_string(),
                property: property.to_string(),
                dimensions,
                // 8-bit weight quantization, on unless the config turns it off
                // (same default as the Cypher and procedure surfaces).
                quantize: opts.take_or("quantize", true)?,
                // IDF query-weight modifier, off unless the config asks for
                // it — same default as the Rust surface (#120).
                idf_modifier: opts.take_or("idf", false)?,
                embedding_config: None,
                metadata: Default::default(),
            })
        }
        other => {
            return Err(opts.invalid(
                "type",
                format!(
                    "is not an index type: '{other}'; use one of btree, hash, bitmap, \
                     label_list, inverted, vector, fulltext, sparse"
                ),
            ));
        }
    };
    Ok(def)
}

/// The plugins installed on `db`, in install order, as
/// `(plugin_id, generation, state)` with the state in lower case.
pub fn plugins_core(db: &Uni) -> Vec<(String, u64, String)> {
    db.plugins()
        .into_iter()
        .map(|(id, handle, state)| {
            (
                id.to_string(),
                handle.generation,
                format!("{state:?}").to_lowercase(),
            )
        })
        .collect()
}

/// Remove the installed plugin `plugin_id` (native or guest-loaded).
///
/// # Errors
/// [`UniError::PluginRefused`] (`NotInstalled`) when no plugin has that id,
/// or (`InUse`) while another installed plugin depends on it.
pub fn remove_plugin_core(db: &Uni, plugin_id: &str) -> Result<(), UniError> {
    let id = uni_plugin::PluginId::parse(plugin_id).map_err(|e| UniError::InvalidArgument {
        arg: "plugin_id".to_owned(),
        message: e.to_string(),
    })?;
    let handle = db.plugin(&id).ok_or_else(|| UniError::PluginRefused {
        plugin: plugin_id.to_owned(),
        reason: uni_db::PluginRefusal::NotInstalled,
        message: "no plugin with this id is installed; see plugins()".to_owned(),
    })?;
    db.remove_plugin(&handle)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every `DataType::type_spec()` must parse back to the same type.
    ///
    /// This is the assertion that keeps the two dialects from drifting.
    /// `type_spec` is what `PropertyMetadata.data_type` reports, and that field
    /// is also an *input* type — `.property(name, spec)` — so a spec a caller
    /// reads off a schema has to be feedable straight back. It was not: the
    /// field used to carry `format!("{:?}")`, so `"BinaryVector { dimensions:
    /// 64 }"` came out and nothing accepted it.
    ///
    /// `Timestamp` is the one documented exception, and is asserted as such
    /// rather than skipped: the parser has always read `"timestamp"` as
    /// `DateTime`, and re-pointing it would silently change the column type of
    /// existing callers.
    #[test]
    fn data_type_specs_round_trip() {
        use uni_common::core::schema::PointType;

        let mut cases = vec![
            DataType::String,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Bool,
            DataType::Date,
            DataType::Time,
            DataType::DateTime,
            DataType::Duration,
            DataType::CypherValue,
            DataType::Bytes,
            DataType::Btic,
            DataType::Point(PointType::Geographic),
            DataType::Point(PointType::Cartesian2D),
            DataType::Point(PointType::Cartesian3D),
            DataType::Vector { dimensions: 128 },
            DataType::SparseVector { dimensions: 30522 },
            DataType::BinaryVector { dimensions: 64 },
            DataType::List(Box::new(DataType::String)),
            DataType::List(Box::new(DataType::Vector { dimensions: 8 })),
            DataType::Map(Box::new(DataType::String), Box::new(DataType::Int64)),
            DataType::Map(
                Box::new(DataType::String),
                Box::new(DataType::List(Box::new(DataType::Float64))),
            ),
        ];
        cases.extend(CRDT_TYPES.iter().map(|ct| DataType::Crdt(ct.clone())));

        for dt in cases {
            let spec = dt.type_spec();
            let back = parse_data_type(&spec).unwrap_or_else(|e| {
                panic!("type_spec() produced {spec:?} for {dt:?}, which does not parse: {e}")
            });
            assert_eq!(
                back, dt,
                "{dt:?} rendered as {spec:?}, which parsed back as {back:?}"
            );
        }

        // The documented asymmetry, pinned so a future change to either side is
        // a deliberate one.
        assert_eq!(DataType::Timestamp.type_spec(), "timestamp");
        assert_eq!(parse_data_type("timestamp"), Ok(DataType::DateTime));
    }

    #[test]
    fn parse_data_type_scalars_and_vector() {
        assert_eq!(parse_data_type("string").unwrap(), DataType::String);
        assert_eq!(
            parse_data_type("vector:128").unwrap(),
            DataType::Vector { dimensions: 128 }
        );
        assert_eq!(
            parse_data_type("list:string").unwrap(),
            DataType::List(Box::new(DataType::String))
        );
    }

    #[test]
    fn parse_data_type_nested_list_vector() {
        // Regression: `split(':').nth(1)` dropped the trailing dim segment, so
        // `list:vector:128` parsed its element as bare "vector" and failed.
        assert_eq!(
            parse_data_type("list:vector:128").unwrap(),
            DataType::List(Box::new(DataType::Vector { dimensions: 128 }))
        );
        // Doubly-nested element types must also recurse fully.
        assert_eq!(
            parse_data_type("list:list:string").unwrap(),
            DataType::List(Box::new(DataType::List(Box::new(DataType::String))))
        );
    }

    #[test]
    fn parse_data_type_empty_list_element_errors() {
        assert!(parse_data_type("list:").is_err());
    }

    #[test]
    fn parse_data_type_map_scalar_and_nested() {
        assert_eq!(
            parse_data_type("map:string:float64").unwrap(),
            DataType::Map(Box::new(DataType::String), Box::new(DataType::Float64))
        );
        // Nested value types recurse on the full remainder after the first ':'.
        assert_eq!(
            parse_data_type("map:string:list:int64").unwrap(),
            DataType::Map(
                Box::new(DataType::String),
                Box::new(DataType::List(Box::new(DataType::Int64)))
            )
        );
        assert_eq!(
            parse_data_type("map:string:vector:8").unwrap(),
            DataType::Map(
                Box::new(DataType::String),
                Box::new(DataType::Vector { dimensions: 8 })
            )
        );
        assert_eq!(
            parse_data_type("map:string:map:string:int64").unwrap(),
            DataType::Map(
                Box::new(DataType::String),
                Box::new(DataType::Map(
                    Box::new(DataType::String),
                    Box::new(DataType::Int64)
                ))
            )
        );
    }

    #[test]
    fn parse_data_type_map_rejects_bad_forms() {
        assert!(parse_data_type("map:int64:string").is_err()); // non-STRING key
        assert!(parse_data_type("map:string").is_err()); // missing value
        assert!(parse_data_type("map:string:").is_err()); // empty value
    }
}
