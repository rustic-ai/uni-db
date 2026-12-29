// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Index lifecycle management: creation, rebuild, and incremental updates for all index types.

use crate::backend::StorageBackend;
use crate::backend::table_names;
use crate::backend::types::{FilterExpr, ScanRequest};
#[cfg(feature = "lance-backend")]
use crate::storage::inverted_index::InvertedIndex;
#[cfg(feature = "lance-backend")]
use crate::storage::sparse_index::SparseVectorIndex;
use crate::storage::vertex::VertexDataset;
use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
#[cfg(feature = "lance-backend")]
use std::collections::HashSet;
use std::sync::Arc;
#[cfg(feature = "lance-backend")]
use tracing::{debug, info, instrument, warn};
use uni_common::core::id::Vid;
#[cfg(feature = "lance-backend")]
use uni_common::core::schema::IndexDefinition;
use uni_common::core::schema::SchemaManager;
#[cfg(feature = "lance-backend")]
use uni_common::core::schema::{
    DistanceMetric, FullTextIndexConfig, InvertedIndexConfig, JsonFtsIndexConfig,
    ScalarIndexConfig, ScalarIndexType, SparseVectorIndexConfig, VectorIndexConfig,
    VectorIndexType,
};
use uni_common::vector_index_opts::{AUTO_SUB_VECTORS, default_refine_factor, default_sub_vectors};

/// What happened when a physical index artifact was — or was not — materialized.
///
/// Every `create_*_index` path registers the index definition in the schema even
/// when the backend refuses to build the artifact: `CREATE INDEX` succeeds before
/// the label has ever been flushed. An index the backend refuses is registered
/// too, but the statement that asked for it returns the error
/// ([`IndexBuild::refused`]).
///
/// The cost used to be paid silently. `IndexMetadata::default()` sets
/// `status: Online` (`uni-common/src/core/schema/index_types.rs:13-17`), so
/// `Online` was what an index got for *existing*, not for being built — and six
/// call sites gated real behaviour on it: `pushdown.rs:166,237,279` and the
/// property lookups of `Schema`. An index whose build had hard-failed still
/// advertised itself to all six. The outcome is therefore recorded.
///
/// The status says whether an artifact may be used, never what was declared: a
/// search takes the metric from `Schema::declared_vector_index` in every state.
///
/// The scope is deliberately narrow: only a build that was *attempted and
/// refused* changes status. A build that was never attempted stays `Online` for
/// now — see [`BuildOutcome::NotAttempted`], where demoting it was tried,
/// measured against the suite, and backed out.
///
/// # Why a failed build is `Stale` and not `Failed`
///
/// `Failed` is terminal: `index_rebuild.rs:72` skips both `Building` and
/// `Failed` when deciding which labels need a rebuild, on the reasoning that
/// they are "already being rebuilt or have permanently failed". Marking a
/// build error `Failed` would therefore convert a *retryable* failure into a
/// permanent one: rows written later can make the same build succeed.
///
/// `Stale` denies every `Online` gate above, which is the correctness fix, while
/// leaving retry behaviour exactly as it is today. It is also the status the
/// flush-driven rebuild path already assigns (`runtime/writer.rs:6000`).
#[cfg(feature = "lance-backend")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BuildOutcome {
    /// The backend materialized the artifact.
    Built,
    /// The backend was asked and refused. The error is logged at the call site.
    Failed,
    /// No build was attempted — the table is not flushed yet, or there is no
    /// backend. The definition is registered; the artifact does not exist.
    ///
    /// **Currently mapped to `Online`, which is a known gap and not an
    /// endorsement.** Marking it `Stale` is the honest reading, but it is not a
    /// safe change today: `pushdown.rs:166` gates the hash-index point lookup on
    /// `status == Online`, and that optimization needs no physical artifact —
    /// `ScalarIndexType::Hash` has no Lance counterpart (it is mapped to BTree
    /// at `:611-616`), and the `issue_57_match_label_hash_index` tests exercise
    /// it against a label that is declared before any flush and never physically
    /// built at all, since auto-rebuild is off by default. Demoting this case
    /// turns those five tests red by disabling a working optimization.
    ///
    /// Closing the gap means separating "the user declared this index" from "an
    /// artifact exists for it" at the six `Online` gates. That is a wider change
    /// than this one and is deliberately left alone.
    NotAttempted,
    /// No artifact is required for this configuration, and the index is
    /// complete without one.
    ///
    /// A vector index whose metric has no ANN backend (`searched_exactly`):
    /// the build is skipped by design and the column is searched exactly. The
    /// *definition* is the index, so it is complete, and `Online`.
    NotRequired,
}

/// Whether a build may rewrite the label table to fill a derived column its
/// index reads: a keyed index's key columns, a JSON full-text index's text,
/// a MUVERA index's FDE.
///
/// A rewrite is `WriteMode::Overwrite`, which drops every Lance index on the
/// table. So a build that rewrites restores the label's other indexes
/// afterwards ([`IndexManager::restore_label_indexes`]), and the builds that
/// restore them never rewrite. Neither does a build inside a flush (its
/// commit would join the flush's unit, and the catalog save naming the column
/// would run ahead of the manifest naming the table version) nor one on a fork
/// (a branch rewrite is a delete-all then an append the branch cannot take).
#[cfg(feature = "lance-backend")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fill {
    /// Rewrite the table to fill them, registered or not: a create, an
    /// upgrade, a rebuild's first phase. The rows written while no such
    /// index was declared carry none.
    Rewrite,
    /// A MUVERA create: rewrite only when this build registers the column.
    /// A registered one is kept current by the flush-time materializer.
    IfUnregistered,
    /// Filled by a rebuild's first phase just now: build over them as they
    /// are, without a rewrite.
    Filled,
    /// Never rewrite. An index that needs one to be built (its columns are
    /// unregistered over a flushed table, or it is recorded without the key
    /// its type now has) is left as it is.
    Never,
}

/// An index of a label that a rebuild of the label's indexes could not build.
#[cfg(feature = "lance-backend")]
#[derive(Debug)]
pub struct FailedBuild {
    /// The declared index, or `None` for the label's default indexes
    /// (`_vid`, `_uid`, `ext_id`).
    pub index: Option<String>,
    /// Whether the storage engine refused the build. The index is recorded
    /// `Stale` and searches scan instead, so work that only restores indexes
    /// goes on. Anything else (a read or a catalog write that failed) is an
    /// error for every caller.
    pub refused: bool,
    /// Why.
    pub error: anyhow::Error,
}

/// The rows of a label's table that are their vertex's newest and not deleted:
/// what the postings of an inverted or a sparse index list.
///
/// The table keeps older versions and tombstones until it is compacted. Built
/// over all of them, a sparse index scored an updated vertex once per version
/// and listed deleted ones, which took the places of real matches among the
/// best `k`.
///
/// # Errors
///
/// The rows have no `_vid`, `_version` or `_deleted` column.
#[cfg(feature = "lance-backend")]
fn newest_live_rows(
    batches: Vec<arrow_array::RecordBatch>,
) -> Result<Vec<arrow_array::RecordBatch>> {
    use arrow_array::{Array, BooleanArray, RecordBatch, UInt64Array};

    fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<T>())
            .ok_or_else(|| anyhow!("the label table's rows have no usable `{name}` column"))
    }

    let mut newest: HashMap<u64, u64> = HashMap::new();
    for batch in &batches {
        let vids = column::<UInt64Array>(batch, "_vid")?;
        let versions = column::<UInt64Array>(batch, "_version")?;
        for (&vid, &version) in vids.values().iter().zip(versions.values()) {
            let slot = newest.entry(vid).or_insert(version);
            *slot = (*slot).max(version);
        }
    }
    batches
        .into_iter()
        .map(|batch| {
            let vids = column::<UInt64Array>(&batch, "_vid")?;
            let versions = column::<UInt64Array>(&batch, "_version")?;
            let deleted = column::<BooleanArray>(&batch, "_deleted")?;
            let keep: BooleanArray = (0..batch.num_rows())
                .map(|i| {
                    let gone = deleted.is_valid(i) && deleted.value(i);
                    Some(!gone && newest.get(&vids.value(i)) == Some(&versions.value(i)))
                })
                .collect();
            Ok(arrow::compute::filter_record_batch(&batch, &keep)?)
        })
        .collect()
}

/// The first of `failed` as an error: what a caller that asked for the
/// indexes reports.
///
/// # Errors
/// `failed` is not empty.
#[cfg(feature = "lance-backend")]
pub fn first_failure(failed: Vec<FailedBuild>) -> Result<()> {
    match failed.into_iter().next() {
        Some(failure) => Err(failure.error),
        None => Ok(()),
    }
}

/// The first of `failed` that the storage engine did not merely refuse, as an
/// error: what work that restores indexes on the way reports. The refused ones
/// are recorded and logged where they were built.
///
/// # Errors
/// `failed` holds one.
#[cfg(feature = "lance-backend")]
pub fn first_fault(failed: Vec<FailedBuild>) -> Result<()> {
    first_failure(failed.into_iter().filter(|f| !f.refused).collect())
}

/// What building one index did, once its outcome is in the catalog.
#[cfg(feature = "lance-backend")]
#[derive(Debug, Default)]
struct IndexBuild {
    /// Whether the label's table was rewritten, which dropped its other
    /// indexes.
    rewrote: bool,
    /// Why the storage engine refused the build; the index is `Stale`.
    refused: Option<anyhow::Error>,
}

#[cfg(feature = "lance-backend")]
impl BuildOutcome {
    /// The metadata an index carries after this outcome.
    ///
    /// `last_built_at` is stamped only on success, which is what makes `Online`
    /// falsifiable: before this, an index registered by any of the
    /// `IndexManager` paths reported `Online` with `last_built_at: None` and
    /// there was no way to tell it apart from one that had genuinely built.
    pub(crate) fn into_metadata(
        self,
        row_count: Option<u64>,
    ) -> uni_common::core::schema::IndexMetadata {
        use uni_common::core::schema::{FTS_ANALYSIS_REVISION, IndexMetadata, IndexStatus};
        // Whatever the outcome, the index now reflects this build's analysis.
        let analysis_revision = FTS_ANALYSIS_REVISION;
        match self {
            BuildOutcome::Built => IndexMetadata {
                status: IndexStatus::Online,
                last_built_at: Some(Utc::now()),
                // Supplied by the caller (`IndexManager::built_row_count`).
                // This used to be left `None` for the rebuild manager to fill
                // in, but the rebuild manager is not on this path, so it never
                // did — and the growth trigger that reads it silently never
                // fired for anything built here.
                row_count_at_build: row_count,
                analysis_revision,
            },
            // Online, but with no `last_built_at`: nothing was built, and
            // claiming a build timestamp would be the same lie in a new field.
            // `NotRequired` is correct to be Online permanently; `NotAttempted`
            // is Online only because demoting it is not yet safe — see the
            // variant's docs.
            // No count for these: nothing was indexed, and a row count would
            // imply a build that did not happen.
            BuildOutcome::NotRequired | BuildOutcome::NotAttempted => IndexMetadata {
                status: IndexStatus::Online,
                last_built_at: None,
                row_count_at_build: None,
                analysis_revision,
            },
            BuildOutcome::Failed => IndexMetadata {
                status: IndexStatus::Stale,
                last_built_at: None,
                row_count_at_build: None,
                analysis_revision,
            },
        }
    }
}

/// Status of an index rebuild task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexRebuildStatus {
    /// Task is waiting to be processed.
    Pending,
    /// Task is currently being processed.
    InProgress,
    /// Task completed successfully.
    Completed,
    /// Task failed with an error.
    Failed,
}

/// Which kinds of a label's indexes an operation covers.
///
/// The vector kind is the approximate-nearest-neighbour family: dense and
/// multi-vector (`IndexDefinition::Vector`, MUVERA included) and sparse-vector
/// (`IndexDefinition::Sparse`) indexes. The scalar kind is every other index:
/// scalar, full-text, JSON full-text and inverted indexes. A bulk load can
/// defer each kind separately (`BulkWriterBuilder::defer_vector_indexes` /
/// `defer_scalar_indexes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexKinds {
    /// Vector, multi-vector and sparse-vector indexes.
    pub vector: bool,
    /// Every other index.
    pub scalar: bool,
}

impl IndexKinds {
    /// Every index kind.
    pub const ALL: Self = Self {
        vector: true,
        scalar: true,
    };

    /// No index kind.
    pub const NONE: Self = Self {
        vector: false,
        scalar: false,
    };

    /// Whether `index` is of the vector kind.
    #[must_use]
    pub fn is_vector_kind(index: &IndexDefinition) -> bool {
        matches!(
            index,
            IndexDefinition::Vector(_) | IndexDefinition::Sparse(_)
        )
    }

    /// Whether this set covers `index`'s kind.
    #[must_use]
    pub fn covers(&self, index: &IndexDefinition) -> bool {
        if Self::is_vector_kind(index) {
            self.vector
        } else {
            self.scalar
        }
    }

    /// Whether this set covers no kind.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.vector && !self.scalar
    }

    /// The kinds in either set.
    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self {
            vector: self.vector || other.vector,
            scalar: self.scalar || other.scalar,
        }
    }

    /// The kinds this set does not cover.
    #[must_use]
    pub fn complement(self) -> Self {
        Self {
            vector: !self.vector,
            scalar: !self.scalar,
        }
    }
}

impl Default for IndexKinds {
    /// Every kind: what a rebuild task persisted before kinds existed means.
    fn default() -> Self {
        Self::ALL
    }
}

/// A task representing an index rebuild operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRebuildTask {
    /// Unique identifier for this task.
    pub id: String,
    /// The label for which indexes are being rebuilt.
    pub label: String,
    /// Current status of the task.
    pub status: IndexRebuildStatus,
    /// When the task was created.
    pub created_at: DateTime<Utc>,
    /// When the task started processing.
    pub started_at: Option<DateTime<Utc>>,
    /// When the task completed (successfully or with failure).
    pub completed_at: Option<DateTime<Utc>>,
    /// Error message if the task failed.
    pub error: Option<String>,
    /// Number of retry attempts.
    pub retry_count: u32,
    /// The kinds of the label's indexes the task rebuilds. A task persisted
    /// before kinds existed rebuilds every kind.
    #[serde(default)]
    pub kinds: IndexKinds,
}

/// Maps a schema [`VectorIndexType`] to the backend's [`VectorIndexParams`].
///
/// The logical MUVERA type is resolved to its `inner` shape by the caller
/// (`create_vector_index_inner`) before reaching here, so a `Muvera` value is a
/// programming error. The `Option<num_partitions>` HNSW default of "auto" is
/// resolved to a single partition, matching the prior raw-`Dataset` mapping.
///
/// # Errors
/// Returns an error if a `Muvera` type reaches this physical-build mapping.
#[cfg(feature = "lance-backend")]
fn to_backend_vector_params(
    metric: DistanceMetric,
    index_type: &VectorIndexType,
) -> Result<crate::backend::types::VectorIndexParams> {
    use crate::backend::types::{VectorIndexKind, VectorIndexParams};
    // `DistanceMetric` here is the schema (uni_common) enum; the backend has its
    // own. Both are `#[non_exhaustive]`, so the catch-all arms are required.
    let backend_metric = match metric {
        DistanceMetric::L2 => crate::backend::types::DistanceMetric::L2,
        DistanceMetric::Cosine => crate::backend::types::DistanceMetric::Cosine,
        DistanceMetric::Dot => crate::backend::types::DistanceMetric::Dot,
        // L1 has no ANN backend; L1 columns are searched exact/brute-force.
        DistanceMetric::L1 => {
            return Err(anyhow!(
                "L1/Manhattan distance does not support an ANN vector index — L1 columns \
                 are searched exact/brute-force. Declare the column without a vector index \
                 (or use cosine/l2/dot if you need ANN)."
            ));
        }
        // Binary metrics apply to `BinaryVector` columns and have no ANN backend
        // here; compute exact distance with `VECTOR_DISTANCE(a, b, 'hamming'|'jaccard')`.
        DistanceMetric::Hamming | DistanceMetric::Jaccard => {
            return Err(anyhow!(
                "{metric:?} distance does not support a vector index — it applies to \
                 BinaryVector columns and is computed exactly via \
                 VECTOR_DISTANCE(a, b, 'hamming'|'jaccard'). Declare the column without a \
                 vector index."
            ));
        }
        other => return Err(anyhow!("Unsupported vector index metric: {:?}", other)),
    };
    let kind = match index_type {
        VectorIndexType::Flat => VectorIndexKind::Flat,
        VectorIndexType::IvfFlat { num_partitions } => VectorIndexKind::IvfFlat {
            num_partitions: *num_partitions,
        },
        VectorIndexType::IvfPq {
            num_partitions,
            num_sub_vectors,
            bits_per_subvector,
        } => VectorIndexKind::IvfPq {
            num_partitions: *num_partitions,
            num_sub_vectors: *num_sub_vectors,
            num_bits: *bits_per_subvector,
        },
        VectorIndexType::IvfSq { num_partitions } => VectorIndexKind::IvfSq {
            num_partitions: *num_partitions,
        },
        VectorIndexType::IvfRq {
            num_partitions,
            num_bits,
        } => VectorIndexKind::IvfRq {
            num_partitions: *num_partitions,
            num_bits: *num_bits,
        },
        VectorIndexType::HnswFlat {
            m,
            ef_construction,
            num_partitions,
        } => VectorIndexKind::HnswFlat {
            m: *m,
            ef_construction: *ef_construction,
            num_partitions: num_partitions.unwrap_or(1),
        },
        VectorIndexType::HnswSq {
            m,
            ef_construction,
            num_partitions,
        } => VectorIndexKind::HnswSq {
            m: *m,
            ef_construction: *ef_construction,
            num_partitions: num_partitions.unwrap_or(1),
        },
        VectorIndexType::HnswPq {
            m,
            ef_construction,
            num_sub_vectors,
            num_partitions,
        } => VectorIndexKind::HnswPq {
            m: *m,
            ef_construction: *ef_construction,
            num_sub_vectors: *num_sub_vectors,
            num_partitions: num_partitions.unwrap_or(1),
        },
        VectorIndexType::Muvera { .. } => {
            return Err(anyhow!(
                "MUVERA must be resolved to its inner index type before the physical build"
            ));
        }
        other => return Err(anyhow!("Unsupported vector index type: {:?}", other)),
    };
    Ok(VectorIndexParams {
        metric: backend_metric,
        kind,
    })
}

/// Manages physical and logical indexes across all vertex datasets.
pub struct IndexManager {
    base_uri: String,
    schema_manager: Arc<SchemaManager>,
    /// Storage backend, when available. Needed only for MUVERA FDE backfill (scan +
    /// `replace_table_atomic`); `None` callers (e.g. some rebuild paths) still build
    /// indexes over already-materialised columns.
    backend: Option<Arc<dyn StorageBackend>>,
    /// The store's read cut, which index datasets this manager writes record
    /// their versions in.
    read_cut: Option<Arc<crate::storage::read_cut::ReadCut>>,
    /// The fork registry, when the store has one: a key column added on
    /// primary widens every live fork branch of the label's table.
    fork_registry: Option<Arc<crate::fork::ForkRegistryHandle>>,
    /// Whether this manager serves a fork. The postings of inverted and sparse
    /// indexes have no branches, so a fork's manager leaves them alone: they
    /// are primary's, and a fork searches by scanning its rows.
    forked: bool,
    /// Whether an index whose build rewrites the label table (a derived
    /// column's backfill) is refused, as in a forked session: on a fork, a
    /// table rewrite is a delete-all then an append on the branch, which a
    /// branch that lacks the new column cannot take. A rebuild after a bulk
    /// load on the fork does rewrite, for columns the branch has.
    refuse_rewrites: bool,
}

impl std::fmt::Debug for IndexManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexManager")
            .field("base_uri", &self.base_uri)
            .finish_non_exhaustive()
    }
}

impl IndexManager {
    /// The row count to stamp on a freshly built index.
    ///
    /// `row_count_at_build` has exactly one consumer: the growth trigger in
    /// `IndexRebuildManager::labels_needing_rebuild`, which is gated on the
    /// value being present. Every `IndexManager` path used to leave it `None`
    /// and defer to the rebuild manager — but `apply()`'s synchronous rebuild
    /// and the flush-time build both come through here and never reach that
    /// manager, so the field stayed empty and the trigger could not fire.
    /// Growth is the only size-based trigger enabled by default
    /// (`growth_trigger_ratio: 0.5`; `max_index_age` is `None`), so an index
    /// built here could grow without bound and never be picked up.
    ///
    /// Counted only for `Built`, and only when a backend is available; a
    /// failure to count is not a build failure, so it warns and leaves the
    /// field empty rather than failing the build.
    #[cfg(feature = "lance-backend")]
    async fn built_row_count(&self, label: &str, outcome: BuildOutcome) -> Option<u64> {
        if outcome != BuildOutcome::Built {
            return None;
        }
        let backend = self.backend.as_ref()?;
        let table = table_names::vertex_table_name(label);
        match backend.count_rows(&table, None).await {
            Ok(count) => Some(count as u64),
            Err(e) => {
                tracing::warn!(
                    %label,
                    %table,
                    error = %e,
                    "index built, but its row count could not be read; the growth \
                     trigger stays disabled for this index"
                );
                None
            }
        }
    }

    /// Create a new `IndexManager` bound to `base_uri` and the given schema, without a
    /// storage backend (MUVERA backfill over pre-existing rows is unavailable).
    pub fn new(base_uri: &str, schema_manager: Arc<SchemaManager>) -> Self {
        Self {
            base_uri: base_uri.to_string(),
            schema_manager,
            backend: None,
            read_cut: None,
            fork_registry: None,
            forked: false,
            refuse_rewrites: false,
        }
    }

    /// Mark this manager as serving a forked session: it writes no postings
    /// and refuses index builds that rewrite a table.
    #[must_use]
    pub fn with_forked(mut self, forked: bool) -> Self {
        self.forked = forked;
        self.refuse_rewrites = forked;
        self
    }

    /// Allow index builds that rewrite a table, on a fork too, for
    /// `StorageManager::rebuild_index_manager`.
    pub(crate) fn with_table_rewrites(mut self) -> Self {
        self.refuse_rewrites = false;
        self
    }

    /// Whether a write of `index`'s postings is skipped because this manager
    /// serves a fork.
    ///
    /// The postings are one dataset for the whole store. Written by a fork,
    /// they listed the fork's rows, and primary's searches missed every row the
    /// fork had changed or did not know of.
    #[cfg(feature = "lance-backend")]
    fn leaves_postings_alone(&self, index: &str) -> bool {
        if self.forked {
            debug!(
                index,
                "a fork writes no postings; its searches scan its rows"
            );
        }
        self.forked
    }

    /// Refuses a table-rewriting index build in a forked session, before
    /// anything is written. Declare the index on primary: a live fork's
    /// branch is widened with the new column, and the fork builds nothing.
    fn refuse_table_rewrite_on_fork(&self, what: &str) -> Result<()> {
        if self.refuse_rewrites {
            return Err(anyhow!(
                "{what} rewrites the label table to fill a derived column, which a forked \
                 session cannot do; declare it on primary, which widens live forks"
            ));
        }
        Ok(())
    }

    /// Widen live fork branches through `registry` when this manager adds a
    /// key column (see [`Self::create_scalar_index`]).
    #[must_use]
    pub fn with_fork_registry(
        mut self,
        registry: Option<Arc<crate::fork::ForkRegistryHandle>>,
    ) -> Self {
        self.fork_registry = registry;
        self
    }

    /// Puts the index datasets this manager writes under the store's cut.
    #[must_use]
    pub fn with_read_cut(mut self, cut: Arc<crate::storage::read_cut::ReadCut>) -> Self {
        self.read_cut = Some(cut);
        self
    }

    /// Attach a storage backend, enabling MUVERA FDE backfill over already-flushed rows.
    pub fn with_backend(mut self, backend: Arc<dyn StorageBackend>) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Serialize writers to a single index's postings dataset.
    ///
    /// The sparse and set-membership inverted indexes persist their postings with an
    /// unconditional `WriteMode::Overwrite`. A DDL `CREATE … INDEX` backfill and a
    /// concurrent flush incremental update both load-modify-overwrite the *same* postings
    /// path; without serialization the second overwrite clobbers the first (a silent lost
    /// update → a vid's posting vanishes from search candidates — issue #95). Keyed by the
    /// postings dataset path, reusing the backend's per-key write-lock map. Returns `None`
    /// when no backend is attached (offline rebuild paths cannot race a flush).
    #[cfg(feature = "lance-backend")]
    async fn postings_write_guard(
        &self,
        postings_path: &str,
    ) -> Option<crate::backend::traits::TableWriteGuard> {
        match self.backend.as_ref() {
            Some(backend) => Some(backend.lock_table_for_write(postings_path).await),
            None => None,
        }
    }

    /// Build and persist an inverted index for set-membership queries. Does
    /// nothing on a fork.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_inverted_index(&self, mut config: InvertedIndexConfig) -> Result<()> {
        if self.leaves_postings_alone(&config.name) {
            return Ok(());
        }
        let label = &config.label;
        let property = &config.property;
        info!(
            "Creating Inverted Index '{}' on {}.{}",
            config.name, label, property
        );

        let schema = self.schema_manager.schema();
        if schema.resolve_label(label).is_none() {
            return Err(anyhow!(
                "Label '{label}' not found{}",
                schema.label_hint(label)
            ));
        }
        check_index_name(&schema, &IndexDefinition::Inverted(config.clone()))?;

        // Serialize this full-rebuild overwrite against a concurrent flush incremental
        // update of the same postings dataset (issue #95).
        let postings_path =
            InvertedIndex::postings_path(&self.base_uri, label, property, self.read_cut.as_ref());
        let _postings_guard = self.postings_write_guard(&postings_path).await;

        let mut index =
            InvertedIndex::open(&self.base_uri, config.clone(), self.read_cut.clone(), false)
                .await?;

        // Backfill from the flushed vertex table via the storage backend. The
        // LanceDB-managed table is not at the raw `{base}/vertices_<label>`
        // path a `VertexDataset` open would target, and the backend read is
        // branch-aware. Mirrors the sparse-index backfill. A not-yet-flushed
        // table legitimately yields an empty index, populated on the next flush.
        let table = table_names::vertex_table_name(label);
        let outcome = if let Some(backend) = self.backend.as_ref() {
            if backend.table_exists(&table).await? {
                let batches = newest_live_rows(backend.scan(ScanRequest::all(&table)).await?)?;
                index
                    .build_from_batches(&batches, |n| info!("Indexed {} terms", n))
                    .await?;
                BuildOutcome::Built
            } else {
                debug!(
                    "Table '{}' not flushed yet; creating empty inverted index (populated on flush)",
                    table
                );
                BuildOutcome::NotAttempted
            }
        } else {
            warn!(
                "No storage backend available; inverted index '{}' left empty (populated on flush)",
                config.name
            );
            BuildOutcome::NotAttempted
        };
        // What this build did, not the status the definition came with: a
        // rebuild of a `Stale` index left it `Stale`.
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);

        self.record_index(IndexDefinition::Inverted(config)).await?;

        Ok(())
    }

    /// Build and persist a vector (ANN) index on an embedding column. This is the SINGLE
    /// build path every creation surface converges on (Cypher DDL, the
    /// `uni.schema.createIndex` procedure, and the Rust/Python schema builders via
    /// `rebuild`), so dense, native-multivector, and MUVERA indexes behave identically.
    ///
    /// For a `Muvera` index it first prepares the derived FDE column (`prepare_muvera_fde`:
    /// register + one-time backfill), then builds the physical single-vector ANN over that
    /// `__fde_*` column with the **Dot** metric (its inner product approximates MaxSim),
    /// while the persisted config stays the MUVERA one so query routing detects it.
    ///
    /// A column with too few rows to train on is not a failure: the index is
    /// recorded, searches scan, and it is trained once the rows are there.
    ///
    /// # Errors
    ///
    /// The declaration is refused (nothing is recorded), the storage engine
    /// refuses the build (the index is recorded `Stale`: searches scan and rank
    /// by its metric, and a rebuild tries again), or a read or the catalog save
    /// fails.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_vector_index(&self, config: VectorIndexConfig) -> Result<()> {
        let (label, name) = (config.label.clone(), config.name.clone());
        self.clear_leftovers(&[IndexDefinition::Vector(config.clone())])
            .await?;
        let build = self
            .create_vector_index_inner(config, Fill::IfUnregistered)
            .await?;
        self.finish_create(&label, name, build).await
    }

    /// Like [`Self::create_vector_index`]; `fill` says whether a MUVERA index's
    /// derived FDE column may be (re)materialised by a table rewrite. A build
    /// the storage engine refuses is recorded and handed back in
    /// [`IndexBuild::refused`], not an `Err`.
    ///
    /// [`Fill::Rewrite`] re-materialises it over ALL current rows even if it was already
    /// registered: full rebuilds ([`Self::rebuild_indexes_for_label`], hence
    /// `db.indexes().rebuild()` and the bulk loader's sync index sync, and compaction's
    /// first phase) use it. The flush-time FDE materializer
    /// (`Writer::materialize_fde_columns`) only runs on the tx write path, so after a BULK
    /// load — or any out-of-band table mutation — the newly written rows have no FDE. A
    /// plain create would hit the "already registered" guard and skip the backfill, leaving
    /// those rows invisible to the FDE ANN (silent empty results). A rebuild must therefore
    /// force a fresh backfill; `splice_fde_batch` recomputes every row's FDE deterministically
    /// and overwrites any stale column, so this is idempotent.
    #[cfg(feature = "lance-backend")]
    async fn create_vector_index_inner(
        &self,
        mut config: VectorIndexConfig,
        fill: Fill,
    ) -> Result<IndexBuild> {
        let unbuildable = {
            // Refused here as at the declaration (`check_index_declaration`): an
            // ANN index is built over a fixed width with a metric that has an
            // ANN backend; otherwise every build would fail later. A definition
            // the catalog already holds was accepted by an earlier release:
            // sub-vector counts that no build can take are replaced below, and
            // what is still wrong with it is a build that was refused.
            let schema = self.schema_manager.schema();
            let declared = IndexDefinition::Vector(config.clone());
            let recorded = schema
                .indexes
                .iter()
                .any(|known| same_index(known, &declared) && known.same_config_as(&declared));
            if !recorded {
                check_index_declaration(&schema, &declared)?;
            }
            // Before the build, which would otherwise be given the
            // `AUTO_SUB_VECTORS` sentinel, and so that a stored schema never
            // contains it.
            resolve_declared_vector_index(&schema, &mut config);
            check_index_declaration(&schema, &IndexDefinition::Vector(config.clone())).err()
        };
        let mut rewrote = false;
        let (outcome, refused) = if let Some(e) = unbuildable {
            warn!(index = %config.name, error = %e, "the vector index cannot be built");
            (BuildOutcome::Failed, Some(e))
        } else if let VectorIndexType::Muvera { inner, .. } = &config.index_type {
            // Register + backfill the derived FDE column (forced on a full rebuild).
            match self.prepare_muvera_fde(&config, fill).await? {
                Some(r) => rewrote = r,
                None => {
                    debug!(
                        index = %config.name,
                        "MUVERA index left as is: its FDE column needs a table rewrite"
                    );
                    return Ok(IndexBuild::default());
                }
            }
            let inner_cfg = VectorIndexConfig {
                name: config.name.clone(),
                label: config.label.clone(),
                property: crate::storage::muvera_index::fde_derived_column(&config.name),
                index_type: (**inner).clone(),
                metric: DistanceMetric::Dot,
                embedding_config: None,
                metadata: config.metadata.clone(),
                default_refine_factor: config.default_refine_factor,
            };
            self.build_physical_vector_index(&inner_cfg).await?
        } else {
            self.build_physical_vector_index(&config).await?
        };
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);
        let on = [config.property.as_str()];
        let refused = refused.map(|e| {
            refused_build(
                "vector",
                &config.name,
                &config.label,
                &on,
                "searches compare",
                e,
            )
        });
        self.record_index(IndexDefinition::Vector(config)).await?;
        Ok(IndexBuild { rewrote, refused })
    }

    /// Prepare a MUVERA index's derived `__fde_*` column: register it as an internal
    /// schema property and, the FIRST time (when it was not already registered), backfill
    /// it over all already-flushed rows via a full table rewrite (scan → splice the FDE
    /// column into the `get_arrow_schema`-sorted position → `replace_table_atomic`),
    /// mirroring the inverted-index "scan all rows at create time" precedent.
    ///
    /// The "already registered" guard makes this cheap on incremental creates: a plain
    /// `create_vector_index` (e.g. when another index on the label is added, or on schema
    /// re-apply) skips the rewrite — on the tx write path the column is kept current by the
    /// flush-time materializer (`Writer::materialize_fde_columns`). [`Fill::Rewrite`]
    /// bypasses that guard for full rebuilds, where the materializer assumption does not
    /// hold (e.g. after a bulk load); see [`Self::create_vector_index_inner`]. No-op for a
    /// non-MUVERA config, an unresolved source dimension, a label with nothing flushed yet,
    /// or when no backend is attached.
    ///
    /// Returns whether the table was rewritten, or `None` when the column is unregistered
    /// over a flushed table and `fill` allows no rewrite: the index cannot be built.
    #[cfg(feature = "lance-backend")]
    async fn prepare_muvera_fde(
        &self,
        config: &VectorIndexConfig,
        fill: Fill,
    ) -> Result<Option<bool>> {
        use crate::storage::muvera_index::fde_spec_for_config;

        let schema = self.schema_manager.schema();
        let Some(spec) = fde_spec_for_config(&schema, config) else {
            return Ok(Some(false));
        };
        spec.params.validate()?;
        if matches!(fill, Fill::Filled | Fill::Never)
            && !schema
                .properties
                .get(&spec.label)
                .is_some_and(|p| p.contains_key(&spec.derived_col))
            && self.label_table_exists(&spec.label).await?
        {
            return Ok(None);
        }

        // Register the derived column. `add_internal_property` is write-lock-guarded and
        // reports whether THIS call inserted it, so two concurrent creates of the same MUVERA
        // index can't both run the (expensive) full-table backfill — only the inserter does.
        let newly_added = self.schema_manager.add_internal_property(
            &spec.label,
            &spec.derived_col,
            uni_common::DataType::Vector {
                dimensions: spec.params.fde_dim(),
            },
            true,
        )?;

        // Backfill when we just registered the column, or when a full rebuild forces it (the
        // flush-time materializer doesn't cover bulk-loaded / out-of-band rows). A plain
        // re-create that finds the column already present relies on that materializer.
        let rewrite = match fill {
            Fill::Rewrite => true,
            Fill::IfUnregistered => newly_added,
            Fill::Filled | Fill::Never => false,
        };
        if !rewrite {
            return Ok(Some(false));
        }

        // Run the backfill; if it FAILS after we just added the column, roll the registration
        // back so the in-memory schema stays consistent with disk and a retry re-adds +
        // re-backfills. Otherwise the retry would see the column registered, skip the
        // backfill, and build the index over an unpopulated FDE column.
        //
        // Crash-window note: the on-disk order is backfill (`replace_table_atomic`) THEN
        // schema save (in `create_vector_index_inner`). A crash in between leaves an orphan
        // `__fde_*` column with no persisted schema entry, which the next create's idempotent
        // rewrite overwrites — self-healing. Persisting the schema first would be worse (a
        // registered column with no data errors reads), and a `Building` marker is not
        // auto-recovered (`labels_needing_rebuild` skips `Building`/`Failed`).
        match self.backfill_fde_column(&spec).await {
            Ok(rewrote) => Ok(Some(rewrote)),
            Err(e) => {
                if newly_added {
                    let _ = self
                        .schema_manager
                        .drop_property(&spec.label, &spec.derived_col);
                }
                Err(e)
            }
        }
    }

    /// Whether `label`'s table exists; `false` with no backend attached.
    #[cfg(feature = "lance-backend")]
    async fn label_table_exists(&self, label: &str) -> Result<bool> {
        match self.backend.as_ref() {
            Some(backend) => {
                backend
                    .table_exists(&table_names::vertex_table_name(label))
                    .await
            }
            None => Ok(false),
        }
    }

    /// Materialize the MUVERA derived FDE column over all currently-flushed rows via a full
    /// table rewrite (scan → recompute each row's FDE → splice into the
    /// `get_arrow_schema`-sorted position → `replace_table_atomic`). No-op (kept registration)
    /// when no backend is attached or the label has nothing flushed yet — create-before-ingest,
    /// where the flush path materializes the column. The caller must have already registered
    /// the derived column in the schema.
    #[cfg(feature = "lance-backend")]
    async fn backfill_fde_column(
        &self,
        spec: &crate::storage::muvera_index::FdeSpec,
    ) -> Result<bool> {
        self.refuse_table_rewrite_on_fork("a multi-vector (MUVERA) index")?;
        use crate::storage::muvera_index::splice_fde_batch;

        let Some(backend) = self.backend.as_ref() else {
            return Ok(false);
        };
        let table = table_names::vertex_table_name(&spec.label);
        // Err propagates (a backend fault must not silently skip the backfill and
        // leave the FDE column NULL); Ok(false) is the create-before-ingest case
        // where the flush path will materialize the column.
        if !backend.table_exists(&table).await? {
            return Ok(false);
        }

        let schema = self.schema_manager.schema();
        let label_id = schema
            .label_id_by_name(&spec.label)
            .ok_or_else(|| anyhow!("MUVERA: label '{}' not found", spec.label))?;
        // Schema already carries the FDE column (registered by the caller) so it's in the
        // arrow schema at the position future flush appends will use.
        let target_schema =
            VertexDataset::new(&self.base_uri, &spec.label, label_id).get_arrow_schema(&schema)?;
        let source_dt = schema
            .properties
            .get(&spec.label)
            .and_then(|p| p.get(&spec.source_prop))
            .map(|m| m.r#type.clone());
        let encoder = uni_common::muvera::FdeEncoder::new(&spec.params)?;

        // Serialize the scan → splice → overwrite against concurrent flush appends.
        // `replace_table_atomic` overwrites the WHOLE vertex table, so a row a flush
        // appends between our scan and our overwrite would be silently dropped —
        // durable loss of committed data (issue #96). The flush append takes this same
        // per-table write lock inside `StorageBackend::write`, so holding it across the
        // read-modify-write makes the two mutually exclusive and guarantees we scan the
        // post-append state. The lock must wrap BOTH the scan and the replace (not just
        // the replace) to close the read→overwrite TOCTOU window.
        let _table_guard = backend.lock_table_for_write(&table).await;

        let batches = backend.scan(ScanRequest::all(&table)).await?;
        let mut new_batches = Vec::with_capacity(batches.len());
        for batch in &batches {
            new_batches.push(splice_fde_batch(
                batch,
                &target_schema,
                spec,
                &encoder,
                source_dt.as_ref(),
            )?);
        }
        backend
            .replace_table_atomic(&table, new_batches, target_schema)
            .await?;
        Ok(true)
    }

    /// Build the physical Lance ANN index described by `config` over `config.property`
    /// with `config.metric`. Does NOT persist the schema index definition — the caller
    /// does, possibly under a different logical config (see MUVERA in
    /// [`Self::create_vector_index`]). With [`BuildOutcome::Failed`] comes the
    /// storage engine's error.
    #[cfg(feature = "lance-backend")]
    async fn build_physical_vector_index(
        &self,
        config: &VectorIndexConfig,
    ) -> Result<(BuildOutcome, Option<anyhow::Error>)> {
        let label = &config.label;
        let property = &config.property;
        info!(
            "Creating vector index '{}' on {}.{}",
            config.name, label, property
        );

        let schema = self.schema_manager.schema();
        if schema.resolve_label(label).is_none() {
            return Err(anyhow!(
                "Label '{label}' not found{}",
                schema.label_hint(label)
            ));
        }

        // No ANN backend compares by this metric: the column is searched
        // exactly, whatever ANN algorithm was declared. The caller still
        // persists the config, which searches read the metric from.
        if searched_exactly(&schema, config) {
            info!(
                "Vector index '{}' uses {:?}, which has no ANN index on this column; \
                 it is searched exactly",
                config.name, config.metric
            );
            return Ok((BuildOutcome::NotRequired, None));
        }

        let params = to_backend_vector_params(config.metric.clone(), &config.index_type)?;
        let table = table_names::vertex_table_name(label);

        let Some(backend) = self.backend.as_ref() else {
            warn!(
                "No storage backend; physical vector index '{}' deferred until a flush",
                config.name
            );
            return Ok((BuildOutcome::NotAttempted, None));
        };

        // Build only once the table is flushed; create-before-flush is a no-op
        // here, and the index is built by the next rebuild. Over too few rows
        // to train on, Lance records the index and trains it when the table is
        // optimized; that is not a failure.
        if backend.table_exists(&table).await? {
            info!(
                "Building physical vector index '{}' on '{}'",
                config.name, table
            );
            let built = match drop_misplaced(backend.as_ref(), &table, &config.name, property).await
            {
                Ok(()) => {
                    backend
                        .create_vector_index(&table, property, &config.name, params)
                        .await
                }
                Err(e) => Err(e),
            };
            match built {
                Ok(()) => {
                    info!("Vector index '{}' created", config.name);
                    Ok((BuildOutcome::Built, None))
                }
                Err(e) => {
                    warn!(
                        "Failed to build physical vector index '{}' on '{}': {:#}",
                        config.name, table, e
                    );
                    Ok((BuildOutcome::Failed, Some(e)))
                }
            }
        } else {
            debug!(
                "Label '{}' not flushed yet; physical vector index '{}' deferred",
                label, config.name
            );
            Ok((BuildOutcome::NotAttempted, None))
        }
    }

    /// Build and persist a scalar (BTree) index for exact-match and range queries.
    ///
    /// A property whose type is indexed through a key (see
    /// [`uni_common::core::schema::IndexKey`]) is built by
    /// `create_keyed_scalar_index`.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_scalar_index(&self, config: ScalarIndexConfig) -> Result<()> {
        let (label, name) = (config.label.clone(), config.name.clone());
        self.clear_leftovers(&[IndexDefinition::Scalar(config.clone())])
            .await?;
        let build = self
            .create_scalar_index_inner(config, Fill::Rewrite)
            .await?;
        self.finish_create(&label, name, build).await
    }

    /// [`Self::create_scalar_index`]; `fill` says whether a keyed index's key
    /// columns may be re-derived by a table rewrite ([`Fill::Rewrite`]: a
    /// create, an upgrade, a rebuild; rows written while no such index was
    /// declared carry no key). A build the storage engine refuses is recorded
    /// and handed back in [`IndexBuild::refused`], not an `Err`.
    #[cfg(feature = "lance-backend")]
    async fn create_scalar_index_inner(
        &self,
        mut config: ScalarIndexConfig,
        fill: Fill,
    ) -> Result<IndexBuild> {
        // Test-only seam (no-op without `failpoints`): a build that fails
        // after its declaration was published.
        fail::fail_point!("index_manager::scalar-build", |_| Err(anyhow!(
            "scalar index build failed (failpoint)"
        )));
        // Recorded without the key its type now has: an upgrade, which
        // re-derives the key whatever is registered.
        let recorded_keyed = config.key.is_some();
        info!(
            "Creating scalar index '{}' on {}.{:?}",
            config.name, config.label, config.properties
        );

        let schema = self.schema_manager.schema();
        if schema.resolve_label(&config.label).is_none() {
            return Err(anyhow!(
                "Label '{}' not found{}",
                config.label,
                schema.label_hint(&config.label)
            ));
        }
        // The key is chosen from the declared type (an index recorded before
        // its type had a key gets one here, at its next build). A column type
        // the index kind cannot index (#356): a new index is refused before
        // anything is built; one already in the catalog is recorded `Failed`,
        // which neither the flush nor the rebuild checker retries, rather than
        // attempted (and logged) at every flush.
        check_index_name(&schema, &IndexDefinition::Scalar(config.clone()))?;
        check_index_properties(&schema, &IndexDefinition::Scalar(config.clone()))?;
        if let Err(reason) = schema.resolve_scalar_index(&mut config) {
            if !schema.records_scalar_index(&config) {
                return Err(anyhow!("Cannot create index '{}': {reason}", config.name));
            }
            warn!(index = %config.name, "{reason}; the index is recorded Failed");
            config.metadata = uni_common::core::schema::IndexMetadata {
                status: uni_common::core::schema::IndexStatus::Failed,
                ..Default::default()
            };
            self.record_index(IndexDefinition::Scalar(config)).await?;
            return Ok(IndexBuild::default());
        }
        if config.key.is_some() {
            return self
                .create_keyed_scalar_index(config, fill, !recorded_keyed)
                .await;
        }
        let label = &config.label;
        let properties = &config.properties;

        let columns: Vec<&str> = properties.iter().map(|s| s.as_str()).collect();
        // Map the schema scalar type to the backend's; anything other than the
        // explicit Bitmap/LabelList falls back to BTree (matching the prior
        // `ScalarIndexParams::default()`).
        let backend_idx_type = match config.index_type {
            ScalarIndexType::Bitmap => crate::backend::types::ScalarIndexType::Bitmap,
            ScalarIndexType::LabelList => crate::backend::types::ScalarIndexType::LabelList,
            _ => crate::backend::types::ScalarIndexType::BTree,
        };
        let table = table_names::vertex_table_name(label);

        let mut refused = None;
        let outcome = if let Some(backend) = self.backend.as_ref() {
            if backend.table_exists(&table).await? {
                info!(
                    "Building physical scalar index '{}' on '{}'",
                    config.name, table
                );
                let column = columns.first().copied().unwrap_or_default();
                let built =
                    match drop_misplaced(backend.as_ref(), &table, &config.name, column).await {
                        Ok(()) => {
                            backend
                                .create_scalar_index(
                                    &table,
                                    &columns,
                                    backend_idx_type,
                                    Some(&config.name),
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    };
                if let Err(e) = built {
                    // The error is reported as-is. It previously read "(table
                    // may be empty)", which guessed at a cause and guessed
                    // wrong for the reachable case — a column that does not
                    // exist, which Lance rejects with exactly that message.
                    warn!(
                        "Failed to build physical scalar index '{}' on '{}': {}",
                        config.name, table, e
                    );
                    refused = Some(e);
                    BuildOutcome::Failed
                } else {
                    info!("Scalar index '{}' created", config.name);
                    BuildOutcome::Built
                }
            } else {
                debug!(
                    "Label '{}' not flushed yet; physical scalar index '{}' deferred",
                    label, config.name
                );
                BuildOutcome::NotAttempted
            }
        } else {
            warn!(
                "No storage backend; physical scalar index '{}' deferred until a flush",
                config.name
            );
            BuildOutcome::NotAttempted
        };
        // Test-only seam (no-op without the `failpoints` feature): the
        // artifact is committed and the catalog does not yet record it.
        fail::fail_point!("index_manager::scalar-built");
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);
        let refused = refused_scalar(&config, refused);

        self.record_index(IndexDefinition::Scalar(config)).await?;

        Ok(IndexBuild {
            rewrote: false,
            refused,
        })
    }

    /// Whether every key column of `key` is registered on `label`.
    #[cfg(feature = "lance-backend")]
    fn key_registered(&self, label: &str, key: &uni_common::core::schema::IndexKey) -> bool {
        let schema = self.schema_manager.schema();
        let props = schema.properties.get(label);
        key.columns
            .iter()
            .all(|c| props.is_some_and(|p| p.contains_key(c)))
    }

    /// Fill a keyed index's key columns, storage first, then the catalog.
    ///
    /// 1. When `rewrite` and the label's table exists, rewrite it with the
    ///    key columns derived from every row ([`Self::backfill_key_columns`]).
    /// 2. Register each key column as an internal property, so every later
    ///    batch build fills it (`derived_rows`).
    /// 3. Widen live fork branches of the table with the key columns, all
    ///    NULL. A branch is never backfilled, and no key is pushed down on a
    ///    fork's view.
    ///
    /// Returns whether the table was rewritten.
    #[cfg(feature = "lance-backend")]
    async fn fill_key_columns(&self, config: &ScalarIndexConfig, rewrite: bool) -> Result<bool> {
        let key = config
            .key
            .clone()
            .ok_or_else(|| anyhow!("index '{}' has no key", config.name))?;
        let label = &config.label;
        let table = table_names::vertex_table_name(label);
        let registered = self.key_registered(label, &key);
        let rewrote = rewrite
            && self.label_table_exists(label).await?
            && self.backfill_key_columns(config).await?;
        let types = key.kind.column_types();
        for (column, ty) in key.columns.iter().zip(&types) {
            self.schema_manager
                .add_internal_property(label, column, ty.clone(), true)?;
        }
        if !registered && let Some(backend) = self.backend.as_ref() {
            let fields: Vec<arrow_schema::Field> = key
                .columns
                .iter()
                .zip(&types)
                .map(|(c, ty)| arrow_schema::Field::new(c, ty.to_arrow(), true))
                .collect();
            crate::storage::manager::StorageManager::widen_fork_branches(
                self.fork_registry.as_ref(),
                backend.as_ref(),
                std::slice::from_ref(&table),
                &fields,
            )
            .await;
        }
        Ok(rewrote)
    }

    /// Build a keyed scalar index: fill its key columns as `fill` allows
    /// ([`Self::fill_key_columns`]), build one BTree per key column, named
    /// `<index>__<role>`, and record the index, which publishes the cut.
    ///
    /// `upgrade` is an index recorded without the key its type now has. Its
    /// key is always re-derived, never trusted: columns registered before a
    /// downgrade were not kept current while it was unkeyed. Under
    /// [`Fill::Never`] an index that needs a rewrite (an upgrade, or key
    /// columns unregistered over a flushed table) is left as it is.
    ///
    /// A refused build is handed back as by [`Self::create_scalar_index_inner`].
    #[cfg(feature = "lance-backend")]
    async fn create_keyed_scalar_index(
        &self,
        mut config: ScalarIndexConfig,
        fill: Fill,
        upgrade: bool,
    ) -> Result<IndexBuild> {
        let key = config
            .key
            .clone()
            .ok_or_else(|| anyhow!("index '{}' has no key", config.name))?;
        let label = config.label.clone();
        let table = table_names::vertex_table_name(&label);
        let table_exists = self.label_table_exists(&label).await?;
        let rewrite = match fill {
            Fill::Rewrite | Fill::IfUnregistered => true,
            Fill::Filled => false,
            Fill::Never => {
                if table_exists && (upgrade || !self.key_registered(&label, &key)) {
                    debug!(
                        index = %config.name,
                        "keyed index left as is: its key needs a table rewrite, which runs \
                         at the next writable open or an explicit rebuild"
                    );
                    return Ok(IndexBuild::default());
                }
                false
            }
        };
        let rewrote = self.fill_key_columns(&config, rewrite).await?;

        let mut refused = None;
        let outcome = match self.backend.as_ref() {
            Some(backend) if table_exists => {
                let mut outcome = BuildOutcome::Built;
                let def = IndexDefinition::Scalar(config.clone());
                for (column, index_name) in key.columns.iter().zip(config.physical_index_names()) {
                    info!(
                        "Building key index '{}' on '{}.{}' for '{}'",
                        index_name, table, column, config.name
                    );
                    let ready = match self.held_by_another(&def, &index_name) {
                        Some(e) => Err(e),
                        None => drop_misplaced(backend.as_ref(), &table, &index_name, column).await,
                    };
                    let built = match ready {
                        Ok(()) => {
                            backend
                                .create_scalar_index(
                                    &table,
                                    &[column.as_str()],
                                    crate::backend::types::ScalarIndexType::BTree,
                                    Some(&index_name),
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    };
                    if let Err(e) = built {
                        warn!(
                            "Failed to build key index '{}' on '{}': {}",
                            index_name, table, e
                        );
                        refused = Some(e);
                        outcome = BuildOutcome::Failed;
                        break;
                    }
                }
                outcome
            }
            Some(_) => {
                debug!(
                    "Label '{}' not flushed yet; keyed scalar index '{}' deferred",
                    label, config.name
                );
                BuildOutcome::NotAttempted
            }
            None => {
                warn!(
                    "No storage backend; keyed scalar index '{}' deferred until a flush",
                    config.name
                );
                BuildOutcome::NotAttempted
            }
        };
        fail::fail_point!("index_manager::scalar-built");
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);
        let refused = refused_scalar(&config, refused);
        self.record_index(IndexDefinition::Scalar(config)).await?;
        Ok(IndexBuild { rewrote, refused })
    }

    /// Rewrites the label's flushed rows with a keyed index's key columns
    /// derived from each row's property value.
    ///
    /// Like [`Self::backfill_json_fts_column`]: reads the newest versions (the
    /// head backend) under the table's write lock, so a flush cannot append
    /// between the scan and the rewrite, and targets the live schema plus the
    /// key columns, which the caller registers only after this succeeds.
    #[cfg(feature = "lance-backend")]
    async fn backfill_key_columns(&self, config: &ScalarIndexConfig) -> Result<bool> {
        self.refuse_table_rewrite_on_fork(&format!("index '{}'", config.name))?;
        use arrow_array::{Array, ArrayRef};

        let (Some(backend), Some(key), [property]) = (
            self.backend.as_ref(),
            config.key.as_ref(),
            config.properties.as_slice(),
        ) else {
            return Ok(false);
        };
        let label = &config.label;
        let table = table_names::vertex_table_name(label);
        let types = key.kind.column_types();
        // The column the key is derived from (`m` for a key path `m.k`).
        let property = key.kind.source_property(property);

        let mut widened = (*self.schema_manager.schema()).clone();
        let version = widened.schema_version;
        let entry = widened.properties.entry(label.clone()).or_default();
        for (column, ty) in key.columns.iter().zip(&types) {
            entry
                .entry(column.clone())
                .or_insert_with(|| uni_common::core::schema::PropertyMeta {
                    r#type: ty.clone(),
                    nullable: true,
                    added_in: version,
                    state: uni_common::core::schema::SchemaElementState::Active,
                    generation_expression: None,
                    description: None,
                    default: None,
                    required_for_writes: false,
                });
        }
        let label_id = widened
            .label_id_by_name(label)
            .ok_or_else(|| anyhow!("keyed index: label '{label}' not found"))?;
        let target_schema =
            VertexDataset::new(&self.base_uri, label, label_id).get_arrow_schema(&widened)?;
        let source_dt = widened
            .properties
            .get(label)
            .and_then(|p| p.get(property))
            .map(|m| m.r#type.clone());

        let _table_guard = backend.lock_table_for_write(&table).await;
        let batches = backend.scan(ScanRequest::all(&table)).await?;
        let mut rewritten = Vec::with_capacity(batches.len());
        for batch in &batches {
            let mut per_column: Vec<Vec<Option<crate::storage::index_keys::KeyValue>>> =
                vec![Vec::with_capacity(batch.num_rows()); key.columns.len()];
            let source = batch.column_by_name(property);
            // A deleted row's slot holds a placeholder, not a value (a BTIC
            // tombstone is 24 zero bytes, which do not decode): its key is
            // NULL, as the batch builder leaves it.
            let deleted = batch.column_by_name("_deleted").and_then(|c| {
                c.as_any()
                    .downcast_ref::<arrow_array::BooleanArray>()
                    .cloned()
            });
            for row in 0..batch.num_rows() {
                let is_deleted = deleted
                    .as_ref()
                    .is_some_and(|d| !d.is_null(row) && d.value(row));
                let value = match source {
                    Some(src) if !is_deleted && !src.is_null(row) => {
                        Some(crate::storage::arrow_convert::arrow_to_value(
                            src.as_ref(),
                            row,
                            source_dt.as_ref(),
                        )?)
                    }
                    _ => None,
                };
                let keys = crate::storage::index_keys::derive(&key.kind, value.as_ref());
                for (slot, k) in per_column.iter_mut().zip(keys) {
                    slot.push(k);
                }
            }
            let mut key_arrays: HashMap<&str, ArrayRef> = HashMap::new();
            for ((column, ty), values) in key.columns.iter().zip(&types).zip(per_column) {
                key_arrays.insert(column.as_str(), key_column_array(ty, values)?);
            }
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
            for field in target_schema.fields() {
                if let Some(array) = key_arrays.get(field.name().as_str()) {
                    columns.push(array.clone());
                } else if let Some(col) = batch.column_by_name(field.name()) {
                    columns.push(col.clone());
                } else {
                    columns.push(arrow_array::new_null_array(
                        field.data_type(),
                        batch.num_rows(),
                    ));
                }
            }
            rewritten.push(arrow_array::RecordBatch::try_new(
                target_schema.clone(),
                columns,
            )?);
        }
        backend
            .replace_table_atomic(&table, rewritten, target_schema)
            .await?;
        Ok(true)
    }

    /// Build any declared scalar or full-text index for `label` whose physical
    /// artifact is missing, now that the table exists.
    ///
    /// [`Self::create_scalar_index`], [`Self::create_fts_index`] and
    /// [`Self::create_json_fts_index`] record `BuildOutcome::NotAttempted` when
    /// the label has not been flushed, because there is no Lance table to build
    /// against. That left the deferral with nowhere to resolve: the flush path
    /// built only the `_vid`/`_uid`/`ext_id` defaults
    /// (`VertexDataset::ensure_default_indexes`), so an index declared before
    /// the first insert kept a registry entry and never gained an artifact. A
    /// user who declared an index up front silently got none, and only an
    /// explicit `db.indexes().rebuild(label)` ever fixed it. This is the
    /// resolution point.
    ///
    /// Idempotent, and cheap when there is nothing to do: the schema is
    /// consulted first, so a label with no declared index of these kinds costs
    /// no backend call at all. Only when one is declared do we list the
    /// physical indexes and build what is absent.
    ///
    /// Vector indexes are materialized by the flush-time FDE path, and uni's
    /// own inverted and sparse indexes are updated incrementally, so none of
    /// them is stranded this way. The Lance index behind `CREATE FULLTEXT
    /// INDEX` is not updated at flush, so it was.
    #[cfg(feature = "lance-backend")]
    pub async fn ensure_declared_indexes(&self, label: &str) -> Result<()> {
        let declared: Vec<IndexDefinition> = {
            let schema = self.schema_manager.schema();
            schema
                .indexes
                .iter()
                .filter(|idx| match idx {
                    IndexDefinition::Scalar(cfg) => cfg.label == label,
                    IndexDefinition::FullText(cfg) => cfg.label == label,
                    IndexDefinition::JsonFullText(cfg) => cfg.label == label,
                    _ => false,
                })
                .cloned()
                .collect()
        };
        if declared.is_empty() {
            return Ok(());
        }

        let Some(backend) = self.backend.as_ref() else {
            return Ok(());
        };
        let table = table_names::vertex_table_name(label);
        if !backend.table_exists(&table).await? {
            return Ok(());
        }

        let existing = backend.list_indexes(&table).await?;
        // A scalar index is matched on the covered column set, not the name:
        // the physical artifact may have been created by a path that named it
        // differently (e.g. `ensure_default_indexes` passes `None`). A
        // full-text index is matched by name too, because a scalar index on the
        // same column would otherwise pass for it; the build path always names
        // it, or its part for each property, after the declaration.
        let covers = |props: &[String]| {
            existing.iter().any(|idx| {
                idx.columns.len() == props.len() && props.iter().all(|p| idx.columns.contains(p))
            })
        };
        let schema = self.schema_manager.schema();
        // One that fails does not stop the others. What the storage engine
        // refused is recorded and does not fail the flush, whose rows are
        // searched without it.
        let mut first_error = None;
        for def in declared {
            // Reuse the single build path for each kind so the outcome-to-status
            // mapping stays in one place; it re-registers the definition with
            // fresh metadata.
            let what = def.name().to_string();
            let built = match def {
                // Matched on the columns it is built on: a keyed index's key
                // columns, each with its own index. `Failed` is permanent (a
                // column type the index cannot index). An index that needs a
                // table rewrite to become keyed is left for the next
                // writable open or an explicit rebuild (`Fill::Never`).
                IndexDefinition::Scalar(config)
                    if self.scalar_needs_build(&schema, &config, &covers) =>
                {
                    info!(
                        "Resolving deferred scalar index '{}' on '{}' at flush",
                        config.name, table
                    );
                    // Inside a flush, whose rows already carry the key when
                    // its columns are registered.
                    self.create_scalar_index_inner(config, Fill::Never)
                        .await
                        .map(|build| build.refused)
                }
                IndexDefinition::FullText(config) => {
                    let def = IndexDefinition::FullText(config.clone());
                    let mut missing = table_parts(&def);
                    // A part whose name another index has can never be built;
                    // the index is `STALE` and a rebuild says why.
                    missing.retain(|(column, name)| {
                        !is_stored(&existing, column, name)
                            && self.held_by_another(&def, name).is_none()
                    });
                    if missing.is_empty() {
                        continue;
                    }
                    info!(
                        "Resolving deferred full-text index '{}' on '{}' at flush",
                        config.name, table
                    );
                    let missing: HashSet<String> =
                        missing.into_iter().map(|(_, name)| name).collect();
                    self.create_fts_index_inner(config, Some(&missing)).await
                }
                IndexDefinition::JsonFullText(config)
                    if !is_stored(&existing, &config.derived_column(), &config.name) =>
                {
                    info!(
                        "Resolving deferred JSON full-text index '{}' on '{}' at flush",
                        config.name, table
                    );
                    // Inside a flush, whose rows already carry the text.
                    self.create_json_fts_index_inner(config, Fill::Never)
                        .await
                        .map(|build| build.refused)
                }
                _ => Ok(None),
            };
            match built {
                Ok(None) => {}
                Ok(Some(e)) => debug!(index = %what, "not built at the flush: {e:#}"),
                Err(e) => {
                    warn!(index = %what, "could not build the index at the flush: {e:#}");
                    first_error.get_or_insert(e);
                }
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    /// Why no part of `def` may be stored as `name`, if another recorded index
    /// has it: building it would replace that one.
    ///
    /// New declarations are refused such a name (`Schema::index_name_clash`);
    /// only a catalog of an earlier release holds both.
    fn held_by_another(&self, def: &IndexDefinition, name: &str) -> Option<anyhow::Error> {
        let schema = self.schema_manager.schema();
        let owner = schema.physical_index_owner(def.label(), name)?;
        (!same_index(owner, def)).then(|| {
            anyhow!(
                "it is stored under the name '{name}', which index '{}' uses; drop one of the \
                 two and declare it under another name",
                owner.name()
            )
        })
    }

    /// Whether a declared scalar index lacks its physical artifact and should
    /// be built at a flush (see [`Self::ensure_declared_indexes`]).
    ///
    /// Matched on the columns it is built on (`covers`): a keyed index is
    /// built when any key column lacks an index. `Failed` is permanent (a
    /// column type the index cannot index). An index that needs a table
    /// rewrite to become keyed (recorded before its type had a key, or its
    /// key columns unregistered) is not built here, inside a flush: it is
    /// upgraded at the next writable open ([`Self::upgrade_keyed_indexes`])
    /// or by an explicit rebuild.
    fn scalar_needs_build(
        &self,
        schema: &uni_common::core::schema::Schema,
        config: &ScalarIndexConfig,
        covers: &dyn Fn(&[String]) -> bool,
    ) -> bool {
        let mut resolved = config.clone();
        let _ = schema.resolve_scalar_index(&mut resolved);
        if Self::needs_key_upgrade(schema, config) {
            debug!(
                index = %config.name,
                "keyed index needs a table rewrite; left for the next writable open"
            );
            return false;
        }
        let columns: Vec<String> = resolved
            .physical_columns()
            .into_iter()
            .map(str::to_string)
            .collect();
        let built = match &resolved.key {
            Some(_) => columns.iter().all(|c| covers(std::slice::from_ref(c))),
            None => covers(&columns),
        };
        !built && config.metadata.status != uni_common::core::schema::IndexStatus::Failed
    }

    /// Whether the recorded scalar index `config` needs a table rewrite to
    /// serve its key: its property's type resolves to a key, and it is
    /// recorded without one (an index from before its type had a key, whose
    /// key columns, even if registered, were not kept current) or its key
    /// columns are unregistered.
    fn needs_key_upgrade(
        schema: &uni_common::core::schema::Schema,
        config: &ScalarIndexConfig,
    ) -> bool {
        let mut resolved = config.clone();
        if schema.resolve_scalar_index(&mut resolved).is_err() {
            return false;
        }
        let Some(key) = &resolved.key else {
            return false;
        };
        let props = schema.properties.get(&config.label);
        config.key.is_none()
            || !key
                .columns
                .iter()
                .all(|c| props.is_some_and(|p| p.contains_key(c)))
    }

    /// Records each index of `names` that no build has completed as not built,
    /// after its build failed with `error` once the catalog already held it:
    /// a vector or a full-text index `STALE`, which a rebuild tries again and
    /// whose searches scan meanwhile, any other `FAILED`. One the storage engine
    /// refused is recorded where it was built; do not name it here.
    ///
    /// For the declaration paths that publish the catalog and then build
    /// (`SchemaBuilder::apply`, `uni.schema.createIndex`,
    /// `uni.schema.createLabel`): left alone, the index would read `ONLINE`
    /// with nothing built. An index a completed build recorded (it carries
    /// `last_built_at`) keeps its status. A failure to record is logged, since
    /// the build's error is the one the caller reports.
    pub async fn record_failed_builds(
        &self,
        names: &[&str],
        error: &(dyn std::fmt::Display + Send + Sync),
    ) {
        use uni_common::core::schema::{IndexDefinition, IndexStatus};
        let mut recorded = false;
        for name in names {
            let status = match self.schema_manager.get_index(name) {
                Some(idx) if idx.metadata().last_built_at.is_some() => continue,
                Some(
                    IndexDefinition::Vector(_)
                    | IndexDefinition::FullText(_)
                    | IndexDefinition::JsonFullText(_),
                ) => IndexStatus::Stale,
                Some(_) => IndexStatus::Failed,
                None => continue,
            };
            match self
                .schema_manager
                .update_index_metadata(name, |meta| meta.status = status.clone())
            {
                Ok(()) => {
                    recorded = true;
                    tracing::warn!(
                        index = %name,
                        status = ?status,
                        error = %error,
                        "index build failed; recorded as not built"
                    );
                }
                Err(e) => {
                    tracing::warn!(index = %name, error = %e, "could not record the failed index build");
                }
            }
        }
        if recorded && let Err(e) = self.schema_manager.save().await {
            tracing::warn!(error = %e, "could not save the status of the index that was not built");
        }
    }

    /// Reconciles each recorded index status with the artifacts on disk, then
    /// rebuilds the indexes found wanting. Returns the names of the indexes
    /// marked `Stale`.
    ///
    /// The declaration paths publish an index to the catalog and then build
    /// it, and a rebuild records `Building` before it builds. A crash between
    /// the two, or a vector index declared before its label had a table (the
    /// flush builds none: [`Self::ensure_declared_indexes`] covers scalar and
    /// full-text indexes only), leaves an index that reads `ONLINE` (or
    /// `BUILDING`, which no trigger picks up) with no artifact behind it.
    ///
    /// An index is marked `Stale` when it is recorded `Building` (no build
    /// survives a process), or recorded `Online` over a label table with rows
    /// that holds no artifact for it: a scalar index whose columns carry no
    /// index, a full-text index that lacks the index of one of its properties,
    /// a JSON full-text or vector index (other than one searched exactly,
    /// which needs none) with no index of its name on its column, a
    /// set-membership inverted or sparse index with no postings dataset. The
    /// `Stale` status is saved first, so a crash during the rebuild that
    /// follows leaves the index `Stale`, never `Online`; then each affected label is rebuilt
    /// as `db.indexes().rebuild(label)` would, reading the head versions. A
    /// failed rebuild is logged and the index stays `Stale` for the rebuild
    /// policy (the rebuild worker when `auto_rebuild_enabled`, otherwise an
    /// explicit rebuild); the open goes on. The caller publishes the read cut.
    ///
    /// An index over a label with no flushed rows is left as recorded: there
    /// is nothing to index, and the first flush builds a scalar or full-text
    /// one. Runs at a writable primary open only; a fork's catalog is never saved.
    ///
    /// # Errors
    ///
    /// A backend listing or row count failed, or the catalog could not be
    /// saved.
    #[cfg(feature = "lance-backend")]
    pub async fn reconcile_index_artifacts(&self) -> Result<Vec<String>> {
        use uni_common::core::schema::IndexStatus;
        if self.forked {
            return Ok(Vec::new());
        }
        let Some(backend) = self.backend.as_ref() else {
            return Ok(Vec::new());
        };
        let schema = self.schema_manager.schema();
        let mut stale: Vec<(String, String)> = Vec::new();
        let mut listed: HashMap<String, Option<Vec<crate::backend::types::IndexInfo>>> =
            HashMap::new();
        for idx in &schema.indexes {
            let label = idx.label().to_string();
            if schema.resolve_label(&label).is_none() {
                continue;
            }
            let status = &idx.metadata().status;
            if *status == IndexStatus::Building {
                stale.push((idx.name().to_string(), label));
                continue;
            }
            if *status != IndexStatus::Online {
                continue;
            }
            if let IndexDefinition::Vector(cfg) = idx
                && searched_exactly(&schema, cfg)
            {
                continue;
            }
            if !listed.contains_key(&label) {
                let table = table_names::vertex_table_name(&label);
                let existing = if backend.table_exists(&table).await?
                    && backend.count_rows(&table, None).await? > 0
                {
                    Some(backend.list_indexes(&table).await?)
                } else {
                    None
                };
                listed.insert(label.clone(), existing);
            }
            let Some(existing) = listed.get(&label).and_then(Option::as_ref) else {
                continue;
            };
            let covers = |props: &[String]| {
                existing.iter().any(|i| {
                    i.columns.len() == props.len() && props.iter().all(|p| i.columns.contains(p))
                })
            };
            let missing = match idx {
                IndexDefinition::Scalar(cfg) => self.scalar_needs_build(&schema, cfg, &covers),
                // uni's own postings datasets, read at the head.
                IndexDefinition::Inverted(cfg) => {
                    !InvertedIndex::open(&self.base_uri, cfg.clone(), self.read_cut.clone(), false)
                        .await?
                        .is_built()
                }
                IndexDefinition::Sparse(cfg) => !SparseVectorIndex::open(
                    &self.base_uri,
                    cfg.clone(),
                    self.read_cut.clone(),
                    false,
                )
                .await?
                .is_built(),
                other => !table_parts(other)
                    .iter()
                    .all(|(column, name)| is_stored(existing, column, name)),
            };
            if missing {
                stale.push((idx.name().to_string(), label));
            }
        }
        drop(schema);
        if stale.is_empty() {
            return Ok(Vec::new());
        }
        for (name, label) in &stale {
            warn!(
                index = %name,
                label = %label,
                "index recorded ONLINE or BUILDING has no artifact; marked STALE and rebuilt"
            );
            self.schema_manager
                .update_index_metadata(name, |m| m.status = IndexStatus::Stale)?;
        }
        self.schema_manager.save().await?;
        let mut labels: Vec<&str> = stale.iter().map(|(_, l)| l.as_str()).collect();
        labels.sort_unstable();
        labels.dedup();
        for label in labels {
            if let Err(e) = self.rebuild_indexes_for_label(label).await {
                warn!(
                    label = %label,
                    error = %e,
                    "could not rebuild the label's indexes at open; they stay STALE"
                );
            }
        }
        Ok(stale.into_iter().map(|(name, _)| name).collect())
    }

    /// Builds the vector indexes an earlier release, a crash or a failed build
    /// left without a usable artifact. Returns the names of those it built.
    ///
    /// Over a label with flushed rows, that is:
    ///
    /// - a `Stale` index with no artifact of its name. [`Self::reconcile_index_artifacts`]
    ///   looks only at what is recorded `Online` or `Building`, and automatic
    ///   rebuilds are off by default, so nothing else would ever build it;
    /// - a PQ index (or a MUVERA index over one) whose artifact covers no
    ///   rows although the column holds enough to train on, `2^bits` vectors.
    ///   Such an artifact is what storage records for a column with too few
    ///   rows. It is trained when the table is optimized, unless it was
    ///   recorded with a sub-vector count that no training accepts, as
    ///   releases before 7.0.0 did.
    ///
    /// Searches are right without them: they compare every row. Each index is
    /// saved as `Stale` before its build, so a crash repeats it. One whose build
    /// fails is recorded `Failed` and logged, so that later opens do not repeat
    /// it; `db.indexes().rebuild(label)` still does. The open goes on. The
    /// caller publishes the read cut.
    ///
    /// Runs at a writable primary open only; a fork's catalog is never saved.
    ///
    /// # Errors
    ///
    /// A backend listing or row count failed, or the catalog could not be
    /// saved.
    #[cfg(feature = "lance-backend")]
    pub async fn build_missing_vector_indexes(&self) -> Result<Vec<String>> {
        use uni_common::core::schema::IndexStatus;
        if self.forked {
            return Ok(Vec::new());
        }
        let Some(backend) = self.backend.as_ref() else {
            return Ok(Vec::new());
        };
        let schema = self.schema_manager.schema();
        let mut missing: Vec<VectorIndexConfig> = Vec::new();
        for idx in &schema.indexes {
            let IndexDefinition::Vector(config) = idx else {
                continue;
            };
            let stale = match config.metadata.status {
                IndexStatus::Stale => true,
                IndexStatus::Online => false,
                IndexStatus::Building | IndexStatus::Failed => continue,
            };
            if schema.resolve_label(&config.label).is_none() || searched_exactly(&schema, config) {
                continue;
            }
            let table = table_names::vertex_table_name(&config.label);
            if !backend.table_exists(&table).await? || backend.count_rows(&table, None).await? == 0
            {
                continue;
            }
            let artifacts: Vec<_> = backend
                .list_indexes(&table)
                .await?
                .into_iter()
                .filter(|info| info.name == config.name)
                .collect();
            let wanted = if artifacts.is_empty() {
                // One recorded `Online` is `reconcile_index_artifacts`' to find.
                stale
            } else if artifacts.iter().any(|info| info.covers_rows) {
                if stale {
                    debug!(
                        index = %config.name,
                        "STALE vector index has an artifact; searches compare the rows it lacks"
                    );
                }
                false
            } else if let Some(least) = pq_training_rows(&config.index_type) {
                let vectors = FilterExpr::IsNotNull(ann_column(config));
                backend.count_rows(&table, Some(&vectors)).await? as u64 >= least
            } else {
                false
            };
            if wanted {
                missing.push(config.clone());
            }
        }
        drop(schema);
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        for config in &missing {
            self.schema_manager
                .update_index_metadata(&config.name, |m| m.status = IndexStatus::Stale)?;
        }
        self.schema_manager.save().await?;

        let mut built = Vec::with_capacity(missing.len());
        for config in missing {
            let name = config.name.clone();
            info!(index = %name, "vector index has no usable artifact; building it");
            if let Err(e) = self.create_vector_index(config).await {
                warn!(
                    index = %name,
                    error = %format!("{e:#}"),
                    "could not build the vector index at open; recorded FAILED"
                );
                self.schema_manager
                    .update_index_metadata(&name, |m| m.status = IndexStatus::Failed)?;
                self.schema_manager.save().await?;
            } else {
                built.push(name);
            }
        }
        Ok(built)
    }

    /// Upgrade every scalar index whose key needs a table rewrite (see
    /// `needs_key_upgrade`): re-derive the key over the label's
    /// flushed rows, build it, and restore the label's other indexes, which
    /// the rewrite dropped. Returns the names of the indexes upgraded.
    ///
    /// Runs at a writable primary open, after recovery and before the store
    /// serves, because a flush never rewrites a table (its commit would join
    /// the flush's unit) and a fork cannot. A failed upgrade is logged and
    /// leaves the index as it was; the open goes on.
    #[cfg(feature = "lance-backend")]
    pub async fn upgrade_keyed_indexes(&self) -> Result<Vec<String>> {
        if self.forked {
            return Ok(Vec::new());
        }
        let pending: Vec<ScalarIndexConfig> = {
            let schema = self.schema_manager.schema();
            schema
                .indexes
                .iter()
                .filter_map(|idx| match idx {
                    IndexDefinition::Scalar(cfg) if Self::needs_key_upgrade(&schema, cfg) => {
                        Some(cfg.clone())
                    }
                    _ => None,
                })
                .collect()
        };
        let mut upgraded = Vec::with_capacity(pending.len());
        for config in pending {
            let name = config.name.clone();
            match self.create_scalar_index(config).await {
                Ok(()) => {
                    info!(index = %name, "scalar index upgraded to a keyed index");
                    upgraded.push(name);
                }
                Err(e) => warn!(
                    index = %name,
                    error = %e,
                    "could not upgrade the index to a keyed index"
                ),
            }
        }
        Ok(upgraded)
    }

    /// Build and persist a full-text search (Lance inverted) index.
    ///
    /// Over several properties it is one storage index for each
    /// ([`FullTextIndexConfig::physical_indexes`]). It is `Online` once all
    /// are built, and `Stale` when the storage engine refuses one; the others
    /// are built and searched all the same, and a search of the one compares
    /// every row. Over flushed rows it is also `Stale`, without an error, while
    /// one of its properties is not declared, as there is no column to index.
    ///
    /// # Errors
    ///
    /// The declaration is refused (nothing is recorded), a read or the catalog
    /// save fails, or the storage engine refuses the build (the index is
    /// recorded).
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_fts_index(&self, config: FullTextIndexConfig) -> Result<()> {
        self.clear_leftovers(&[IndexDefinition::FullText(config.clone())])
            .await?;
        match self.create_fts_index_inner(config, None).await? {
            Some(refused) => Err(refused),
            None => Ok(()),
        }
    }

    /// [`Self::create_fts_index`], building only the storage indexes named in
    /// `missing` when it is given, because the table has the others. Returns
    /// the first refusal of the storage engine, once the index is recorded.
    #[cfg(feature = "lance-backend")]
    async fn create_fts_index_inner(
        &self,
        mut config: FullTextIndexConfig,
        missing: Option<&HashSet<String>>,
    ) -> Result<Option<anyhow::Error>> {
        let label = &config.label;
        info!(
            "Creating FTS index '{}' on {}.{:?}",
            config.name, label, config.properties
        );

        // An unknown label or an invalid analyzer is refused whether or not
        // the label has rows yet, as at the declaration.
        let schema = self.schema_manager.schema();
        let def = IndexDefinition::FullText(config.clone());
        // One recorded by an earlier release, on a property that holds no text,
        // is a build that is refused.
        check_index_declaration(&schema, &def)?;

        let table = table_names::vertex_table_name(label);

        let mut refused: Option<anyhow::Error> = None;
        let outcome = if let Some(backend) = self.backend.as_ref() {
            if backend.table_exists(&table).await? {
                let mut outcome = BuildOutcome::Built;
                for (property, name) in config.physical_indexes() {
                    let declared = schema
                        .label_properties(label)
                        .is_some_and(|properties| properties.contains_key(property));
                    if !declared {
                        debug!(
                            "'{table}' has no column '{property}'; physical FTS index '{name}' \
                             deferred until the property is declared"
                        );
                        outcome = BuildOutcome::Failed;
                        continue;
                    }
                    let held = self.held_by_another(&def, &name);
                    if held.is_none() && missing.is_some_and(|missing| !missing.contains(&name)) {
                        continue;
                    }
                    info!("Building physical FTS index '{name}' on '{table}'");
                    let ready = match held {
                        Some(e) => Err(e),
                        None => drop_misplaced(backend.as_ref(), &table, &name, property).await,
                    };
                    let built = match ready {
                        Ok(()) => {
                            backend
                                .create_fts_index(
                                    &table,
                                    &[property],
                                    Some(&name),
                                    &config.tokenizer,
                                    config.with_positions,
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    };
                    if let Err(e) = built {
                        warn!("Failed to build physical FTS index '{name}' on '{table}': {e:#}");
                        outcome = BuildOutcome::Failed;
                        refused.get_or_insert(e);
                    } else {
                        info!("FTS index '{name}' created");
                    }
                }
                outcome
            } else {
                debug!(
                    "Label '{}' not flushed yet; physical FTS index '{}' deferred",
                    label, config.name
                );
                BuildOutcome::NotAttempted
            }
        } else {
            warn!(
                "No storage backend; physical FTS index '{}' deferred until a flush",
                config.name
            );
            BuildOutcome::NotAttempted
        };
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);
        let on: Vec<&str> = config.properties.iter().map(String::as_str).collect();
        let refused = refused.map(|e| {
            refused_build(
                "full-text",
                &config.name,
                &config.label,
                &on,
                "searches read",
                e,
            )
        });

        self.record_index(IndexDefinition::FullText(config)).await?;

        Ok(refused)
    }

    /// Creates a JSON full-text index on a column.
    ///
    /// The index is a Lance inverted index on the column's derived text
    /// column ([`JsonFtsIndexConfig::derived_column`]), which every write of
    /// the label's table fills from the source value
    /// (`VertexDataset::build_record_batch_with_timestamps`). Rows already
    /// flushed are backfilled first, in storage before the catalog names the
    /// column, so the catalog is never ahead of the table.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_json_fts_index(&self, config: JsonFtsIndexConfig) -> Result<()> {
        // Always re-derived: rows written while no such index was declared
        // (before it, or after a drop) carry no text.
        let (label, name) = (config.label.clone(), config.name.clone());
        self.clear_leftovers(&[IndexDefinition::JsonFullText(config.clone())])
            .await?;
        let build = self
            .create_json_fts_index_inner(config, Fill::Rewrite)
            .await?;
        self.finish_create(&label, name, build).await
    }

    /// Fill a JSON full-text index's text column, storage first: rewrite the
    /// table with it when `rewrite` and the table exists, then register it.
    /// Returns whether the table was rewritten.
    #[cfg(feature = "lance-backend")]
    async fn fill_json_fts_column(
        &self,
        config: &JsonFtsIndexConfig,
        rewrite: bool,
    ) -> Result<bool> {
        let label = &config.label;
        let rewrote = rewrite
            && self.label_table_exists(label).await?
            && self.backfill_json_fts_column(config).await?;
        self.schema_manager.add_internal_property(
            label,
            &config.derived_column(),
            uni_common::DataType::String,
            true,
        )?;
        Ok(rewrote)
    }

    /// [`Self::create_json_fts_index`] as `fill` allows. A build the storage
    /// engine refuses is recorded and handed back in [`IndexBuild::refused`],
    /// not an `Err`. Under [`Fill::Never`] / [`Fill::Filled`] an index
    /// whose text column is unregistered over a flushed table is left as is.
    #[cfg(feature = "lance-backend")]
    async fn create_json_fts_index_inner(
        &self,
        mut config: JsonFtsIndexConfig,
        fill: Fill,
    ) -> Result<IndexBuild> {
        let label = config.label.clone();
        let derived = config.derived_column();
        let (label, derived) = (&label, &derived);
        info!(
            "Creating JSON FTS index '{}' on {}.{} (text column {})",
            config.name, label, config.column, derived
        );

        let schema = self.schema_manager.schema();
        if schema.resolve_label(label).is_none() {
            return Err(anyhow!(
                "Label '{label}' not found{}",
                schema.label_hint(label)
            ));
        }
        check_index_name(&schema, &IndexDefinition::JsonFullText(config.clone()))?;
        check_index_properties(&schema, &IndexDefinition::JsonFullText(config.clone()))?;
        let registered = schema
            .properties
            .get(label)
            .is_some_and(|p| p.contains_key(derived.as_str()));

        let table = table_names::vertex_table_name(label);
        let table_exists = self.label_table_exists(label).await?;
        let rewrite = match fill {
            Fill::Rewrite => true,
            Fill::IfUnregistered => !registered,
            Fill::Filled | Fill::Never => {
                if table_exists && !registered {
                    debug!(
                        index = %config.name,
                        "JSON full-text index left as is: its text column needs a table rewrite"
                    );
                    return Ok(IndexBuild::default());
                }
                false
            }
        };
        let rewrote = self.fill_json_fts_column(&config, rewrite).await?;

        let mut refused = None;
        let outcome = if let Some(backend) = self.backend.as_ref() {
            if table_exists {
                info!(
                    "Building physical JSON FTS index '{}' on '{}.{}'",
                    config.name, table, derived
                );
                let built =
                    match drop_misplaced(backend.as_ref(), &table, &config.name, derived).await {
                        Ok(()) => {
                            backend
                                .create_fts_index(
                                    &table,
                                    &[derived.as_str()],
                                    Some(&config.name),
                                    &uni_common::core::schema::TokenizerConfig::Standard,
                                    config.with_positions,
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    };
                if let Err(e) = built {
                    warn!(
                        "Failed to build physical JSON FTS index '{}' on '{}': {}",
                        config.name, table, e
                    );
                    refused = Some(e);
                    BuildOutcome::Failed
                } else {
                    info!("JSON FTS index '{}' created", config.name);
                    BuildOutcome::Built
                }
            } else {
                debug!(
                    "Label '{}' not flushed yet; physical JSON FTS index '{}' deferred",
                    label, config.name
                );
                BuildOutcome::NotAttempted
            }
        } else {
            warn!(
                "No storage backend; physical JSON FTS index '{}' deferred until a flush",
                config.name
            );
            BuildOutcome::NotAttempted
        };
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);
        let on = [config.column.as_str()];
        let refused = refused.map(|e| {
            refused_build(
                "JSON full-text",
                &config.name,
                &config.label,
                &on,
                "searches read",
                e,
            )
        });

        self.record_index(IndexDefinition::JsonFullText(config))
            .await?;

        Ok(IndexBuild { rewrote, refused })
    }

    /// Rewrites the label's flushed rows with the JSON full-text index's
    /// derived text column filled from each row's source value.
    ///
    /// Reads the newest versions (`self.backend` is the head backend) and
    /// holds the table's write lock across the scan and the rewrite, so a
    /// flush cannot append between them (issue #96's rule for the MUVERA
    /// backfill). The target schema is the live one plus the derived column,
    /// which the caller adds to the catalog only after this succeeds.
    #[cfg(feature = "lance-backend")]
    async fn backfill_json_fts_column(&self, config: &JsonFtsIndexConfig) -> Result<bool> {
        self.refuse_table_rewrite_on_fork(&format!("JSON full-text index '{}'", config.name))?;
        use arrow_array::{Array, ArrayRef, StringArray};

        let Some(backend) = self.backend.as_ref() else {
            return Ok(false);
        };
        let label = &config.label;
        let derived = config.derived_column();
        let table = table_names::vertex_table_name(label);

        let mut widened = (*self.schema_manager.schema()).clone();
        widened
            .properties
            .entry(label.clone())
            .or_default()
            .entry(derived.clone())
            .or_insert_with(|| uni_common::core::schema::PropertyMeta {
                r#type: uni_common::DataType::String,
                nullable: true,
                added_in: widened.schema_version,
                state: uni_common::core::schema::SchemaElementState::Active,
                generation_expression: None,
                description: None,
                default: None,
                required_for_writes: false,
            });
        let label_id = widened
            .label_id_by_name(label)
            .ok_or_else(|| anyhow!("JSON FTS: label '{label}' not found"))?;
        let target_schema =
            VertexDataset::new(&self.base_uri, label, label_id).get_arrow_schema(&widened)?;
        let source_dt = widened
            .properties
            .get(label)
            .and_then(|p| p.get(&config.column))
            .map(|m| m.r#type.clone());

        let _table_guard = backend.lock_table_for_write(&table).await;
        let batches = backend.scan(ScanRequest::all(&table)).await?;
        let mut rewritten = Vec::with_capacity(batches.len());
        for batch in &batches {
            let texts: Vec<Option<String>> = match batch.column_by_name(&config.column) {
                Some(src) => (0..batch.num_rows())
                    .map(|row| {
                        if src.is_null(row) {
                            return Ok(None);
                        }
                        let value = crate::storage::arrow_convert::arrow_to_value(
                            src.as_ref(),
                            row,
                            source_dt.as_ref(),
                        )?;
                        Ok(uni_common::core::schema::json_fts_text(
                            &value,
                            &config.paths,
                        ))
                    })
                    .collect::<Result<_>>()?,
                None => vec![None; batch.num_rows()],
            };
            let text_column: ArrayRef = Arc::new(StringArray::from(texts));
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
            for field in target_schema.fields() {
                if field.name() == &derived {
                    columns.push(text_column.clone());
                } else if let Some(col) = batch.column_by_name(field.name()) {
                    columns.push(col.clone());
                } else {
                    columns.push(arrow_array::new_null_array(
                        field.data_type(),
                        batch.num_rows(),
                    ));
                }
            }
            rewritten.push(arrow_array::RecordBatch::try_new(
                target_schema.clone(),
                columns,
            )?);
        }
        backend
            .replace_table_atomic(&table, rewritten, target_schema)
            .await?;
        Ok(true)
    }

    /// Records `def` in the catalog.
    ///
    /// A new index is DDL: it is built on a draft and published only once the
    /// catalog save succeeds. It used to be added to the live catalog and then
    /// saved, so a failed save reported `Err` while the live catalog kept the
    /// index, for the next commit's `save_if_dirty` to persist (#366 K1, found
    /// by the fault model: `CREATE INDEX` with the catalog save failing).
    ///
    /// A definition the catalog already records (same kind, name and label,
    /// and for a scalar index the same properties) is a build-status update:
    /// the flush and rebuild paths record an index's outcome after building
    /// it, and they run inside a flush, where taking the DDL order
    /// (`SchemaManager::transact`) could wait on a DDL that waits on the
    /// flush. It is applied to the live catalog and saved, as non-DDL
    /// bookkeeping is: a failed save leaves the newer status live, which the
    /// artifact already on disk makes true, for a later save to write.
    ///
    /// # Errors
    /// The definition is refused, or the catalog save fails.
    async fn record_index(&self, def: IndexDefinition) -> Result<()> {
        let recorded = self
            .schema_manager
            .schema()
            .indexes
            .iter()
            .any(|existing| same_index(existing, &def));
        if recorded {
            self.schema_manager.add_index(def)?;
            return self.schema_manager.save().await;
        }
        self.schema_manager
            .transact(|draft| draft.add_index(def.clone()), |_| async { Ok(()) })
            .await
    }

    /// Drops the index `name`: `DROP INDEX` and `uni.schema.dropIndex`.
    ///
    /// What storage holds of it goes first, every part of an index built as
    /// several, and the catalog entry only once all of it is gone. A failure or
    /// a crash in between leaves the index declared: the next open or a rebuild
    /// builds what is missing, or the drop is asked for again.
    ///
    /// # Errors
    ///
    /// No index has the name (`UniError::IndexNotFound`); the session is on a
    /// fork; a part could not be dropped or the catalog not saved, and the
    /// index is still declared.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn drop_index(&self, name: &str) -> Result<()> {
        self.refuse_ddl_on_fork()?;
        info!("Dropping index '{}'", name);

        let idx_def = self.schema_manager.get_index(name).ok_or_else(|| {
            uni_common::UniError::IndexNotFound {
                index: name.to_string(),
            }
        })?;
        self.drop_stored_parts(&idx_def).await?;

        // The catalog half is one draft, published only once saved: a failed
        // save leaves the index recorded (its artifact is rebuilt), never
        // dropped live and reported as failed for a later commit to persist.
        self.schema_manager
            .transact(
                |draft| {
                    draft.remove_index(name)?;
                    // A JSON full-text index's derived text column goes with
                    // the last index on its column: left registered, it was
                    // carried, unfilled, on every later row. The Lance column
                    // stays, invisible to a catalog that does not name it;
                    // re-creating the index backfills it.
                    if let IndexDefinition::JsonFullText(cfg) = &idx_def {
                        let still_indexed = draft.schema().indexes.iter().any(|idx| {
                            matches!(idx, IndexDefinition::JsonFullText(other)
                                if other.label == cfg.label && other.column == cfg.column)
                        });
                        if !still_indexed {
                            let derived = cfg.derived_column();
                            if let Err(e) = draft.drop_property(&cfg.label, &derived) {
                                debug!(
                                    "derived column '{derived}' of '{name}' was not registered: {e}"
                                );
                            }
                        }
                    }
                    // Likewise a keyed index's key columns, with the last
                    // index that uses them.
                    if let IndexDefinition::Scalar(cfg) = &idx_def
                        && let Some(key) = &cfg.key
                    {
                        for column in &key.columns {
                            let still_used = draft.schema().indexes.iter().any(|idx| {
                                matches!(idx, IndexDefinition::Scalar(other)
                                    if other.label == cfg.label
                                        && other.key.as_ref().is_some_and(|k| k.columns.contains(column)))
                            });
                            if !still_used
                                && let Err(e) = draft.drop_property(&cfg.label, column)
                            {
                                debug!("key column '{column}' of '{name}' was not registered: {e}");
                            }
                        }
                    }
                    Ok(())
                },
                |_| async { Ok(()) },
            )
            .await?;
        Ok(())
    }

    /// Drops what the table of its label holds of `def`: nothing if it was never
    /// built, one storage index for each key column of a keyed index and for
    /// each property of a full-text index over several.
    #[cfg(feature = "lance-backend")]
    async fn drop_stored_parts(&self, def: &IndexDefinition) -> Result<()> {
        use uni_common::core::schema::IndexStatus;
        let mut parts = def.physical_index_names();
        // Another index has the name in a catalog of an earlier release.
        parts.retain(|part| self.held_by_another(def, part).is_none());
        let table = table_names::vertex_table_name(def.label());
        let Some(backend) = self.backend.as_ref().filter(|_| !parts.is_empty()) else {
            return Ok(());
        };
        if !backend.table_exists(&table).await? {
            return Ok(());
        }
        let stored = backend.list_indexes(&table).await?;
        parts.retain(|part| stored.iter().any(|index| index.name == *part));
        for (dropped, part) in parts.iter().enumerate() {
            let Err(e) = backend.drop_index(&table, part).await else {
                info!("Physical index '{part}' dropped from '{table}'");
                continue;
            };
            if dropped > 0 {
                let recorded = match self
                    .schema_manager
                    .update_index_metadata(def.name(), |meta| meta.status = IndexStatus::Stale)
                {
                    Ok(()) => self.schema_manager.save().await,
                    Err(e) => Err(e),
                };
                if let Err(e) = recorded {
                    warn!(index = def.name(), error = %e, "could not record the index STALE");
                }
            }
            let what = format!(
                "index '{}' could not be dropped and is still declared: {e:#}",
                def.name()
            );
            return Err(e.context(what));
        }
        Ok(())
    }

    /// Refuses index DDL in a forked session, whose catalog is a merged view of
    /// primary's that is never saved.
    ///
    /// # Errors
    ///
    /// This manager serves a fork.
    pub fn refuse_ddl_on_fork(&self) -> Result<()> {
        if self.forked {
            return Err(anyhow!(
                "index DDL is not supported on a forked session; declare the index on \
                 primary (live forks are widened), or build a fork-local index with \
                 Session::build_fork_local_index"
            ));
        }
        Ok(())
    }

    /// Drops what storage still holds of dropped indexes and one of `new` could
    /// be taken for: an index under a name one of `new` is built as, or on a
    /// column of one, that belongs to no recorded index.
    ///
    /// Releases up to 7.0.1 left it behind (`uni.schema.dropIndex` dropped the
    /// catalog entry alone), and so does a crash between a build and its
    /// record. A text index left with another analyzer was then searched, or
    /// kept the new one from being built. Called before an index is recorded;
    /// one of `new` that is recorded already is skipped. A fork drops nothing.
    ///
    /// # Errors
    ///
    /// The table's indexes could not be listed, or one could not be dropped.
    #[cfg(feature = "lance-backend")]
    pub async fn clear_leftovers(&self, new: &[IndexDefinition]) -> Result<()> {
        let Some(backend) = self.backend.as_ref().filter(|_| !self.forked) else {
            return Ok(());
        };
        let schema = self.schema_manager.schema();
        for def in new {
            if schema.indexes.iter().any(|known| same_index(known, def)) {
                continue;
            }
            let mut def = def.clone();
            if let IndexDefinition::Scalar(config) = &mut def {
                // For the key it is built on; a refusal is the declaration's to
                // report.
                let _ = schema.resolve_scalar_index(config);
            }
            let names = def.physical_index_names();
            let table = table_names::vertex_table_name(def.label());
            if names.is_empty() || !backend.table_exists(&table).await? {
                continue;
            }
            let mut columns: Vec<String> = def.properties().iter().map(|p| (*p).into()).collect();
            columns.extend(table_parts(&def).into_iter().map(|(column, _)| column));
            let all = backend.list_indexes(&table).await?;
            for stored in &all {
                let is_named = names.contains(&stored.name);
                let could_be_taken = is_named || stored.columns.iter().any(|c| columns.contains(c));
                // A scalar index is known by its columns: an earlier release
                // may have stored it under another name. That one stays.
                let serves_a_scalar = !is_named
                    && schema.indexes.iter().any(|index| {
                        let IndexDefinition::Scalar(config) = index else {
                            return false;
                        };
                        let own = index.physical_index_names();
                        index.label() == def.label()
                            && config.physical_columns() == stored.columns
                            && !all.iter().any(|other| own.contains(&other.name))
                    });
                let is_owned = schema
                    .indexes
                    .iter()
                    .any(|i| i.label() == def.label() && i.name() == stored.name)
                    || schema
                        .physical_index_owner(def.label(), &stored.name)
                        .is_some();
                if !could_be_taken || is_owned || serves_a_scalar || is_on_engine_column(stored) {
                    continue;
                }
                info!(
                    index = %stored.name,
                    table = %table,
                    "dropping what storage still holds of a dropped index"
                );
                backend.drop_index(&table, &stored.name).await?;
            }
        }
        Ok(())
    }

    /// Ends a create that recorded its index: restores the label's other
    /// indexes if the build rewrote the table, whatever became of this one, and
    /// returns why this one was refused.
    #[cfg(feature = "lance-backend")]
    async fn finish_create(&self, label: &str, name: String, build: IndexBuild) -> Result<()> {
        let restored = if build.rewrote {
            let skip = HashSet::from([name]);
            first_fault(
                self.restore_label_indexes(label, &HashSet::new(), &skip, false, IndexKinds::ALL)
                    .await,
            )
        } else {
            Ok(())
        };
        match build.refused {
            Some(e) => Err(e),
            None => restored,
        }
    }

    /// Rebuild all indexes registered for `label` from scratch.
    ///
    /// In three phases, because a table rewrite drops every Lance index on
    /// the table:
    ///
    /// 1. every rewrite the label's indexes need (a MUVERA FDE, a JSON
    ///    full-text index's text, a keyed index's key), each followed at once
    ///    by its column's registration, storage first
    ///    (`fill_derived_columns`);
    /// 2. the label's default indexes (`_vid`, `_uid`, `ext_id`);
    /// 3. every declared index, with no table rewrite.
    ///
    /// An index whose key needs a rewrite to become keyed (an upgrade) is
    /// upgraded here: phase 1 re-derives its key.
    ///
    /// # Errors
    ///
    /// The first index that could not be built, a refused one
    /// included; every other index has been built all the same. Callers that
    /// only restore indexes on the way, or that need to know which failed, use
    /// [`Self::rebuild_indexes_for_label_kinds`].
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn rebuild_indexes_for_label(&self, label: &str) -> Result<()> {
        first_failure(
            self.rebuild_indexes_for_label_kinds(label, IndexKinds::ALL)
                .await,
        )
    }

    /// [`Self::rebuild_indexes_for_label`], building only the declared
    /// indexes of `kinds` in phase 3, and returning what could not be built.
    ///
    /// Phases 1 and 2 run whatever `kinds` holds: they rewrite derived
    /// columns and restore the default indexes, which every reader needs.
    ///
    /// One failure never stops the others. Each index in the result is
    /// recorded as not built (never `Online`); the rest are built and
    /// recorded.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn rebuild_indexes_for_label_kinds(
        &self,
        label: &str,
        kinds: IndexKinds,
    ) -> Vec<FailedBuild> {
        info!("Rebuilding {:?} indexes for label '{}'", kinds, label);
        self.fill_and_restore(label, false, kinds).await
    }

    /// Phases 1 to 3 of [`Self::rebuild_indexes_for_label`]; `muvera_only` as
    /// in [`Self::fill_derived_columns`].
    #[cfg(feature = "lance-backend")]
    async fn fill_and_restore(
        &self,
        label: &str,
        muvera_only: bool,
        kinds: IndexKinds,
    ) -> Vec<FailedBuild> {
        let (filled, mut failed) = self.fill_derived_columns(label, muvera_only).await;
        // An index whose derived column could not be filled has nothing to be
        // built over.
        let skip: HashSet<String> = failed.iter().filter_map(|f| f.index.clone()).collect();
        failed.extend(
            self.restore_label_indexes(label, &filled, &skip, true, kinds)
                .await,
        );
        failed
    }

    /// Restore `label`'s indexes after a vertex compaction replaced its table.
    ///
    /// The compaction's batch already carries every registered derived column
    /// it can compute (key columns and JSON full-text text are filled at batch
    /// build), so only a MUVERA FDE is re-materialised (the flush-time
    /// materializer does not cover bulk-loaded rows); then phases 2 and 3 of
    /// [`Self::rebuild_indexes_for_label`].
    ///
    /// # Errors
    ///
    /// The first index that could not be restored, once every other one has
    /// been. An index the storage engine refuses is not an error here:
    /// it is recorded `Stale` and logged, and must not keep a label from being
    /// compacted.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn restore_indexes_after_compaction(&self, label: &str) -> Result<()> {
        first_fault(self.fill_and_restore(label, true, IndexKinds::ALL).await)
    }

    /// Phase 1 of [`Self::rebuild_indexes_for_label`]: every table rewrite
    /// the label's declared indexes need, each followed by its column's
    /// registration. `muvera_only` limits it to MUVERA FDE columns.
    ///
    /// Returns the keyed scalar indexes whose keys it filled, and the indexes
    /// whose columns it could not fill.
    #[cfg(feature = "lance-backend")]
    async fn fill_derived_columns(
        &self,
        label: &str,
        muvera_only: bool,
    ) -> (HashSet<String>, Vec<FailedBuild>) {
        let declared: Vec<IndexDefinition> = self
            .schema_manager
            .schema()
            .indexes
            .iter()
            .filter(|idx| idx.label() == label)
            .cloned()
            .collect();
        let mut filled = HashSet::new();
        let mut failed = Vec::new();
        for index in declared {
            let name = index.name().to_string();
            let result = match index {
                // A full rebuild must force the MUVERA FDE backfill: bulk-loaded / reopened
                // rows aren't covered by the flush-time materializer (see
                // `create_vector_index_inner`).
                IndexDefinition::Vector(cfg) => self
                    .prepare_muvera_fde(&cfg, Fill::Rewrite)
                    .await
                    .map(|_| ()),
                _ if muvera_only => Ok(()),
                // A rebuild re-derives the text column: bulk-loaded rows may
                // predate it.
                IndexDefinition::JsonFullText(cfg) => {
                    self.fill_json_fts_column(&cfg, true).await.map(|_| ())
                }
                IndexDefinition::Scalar(mut cfg) => {
                    let keyed = self
                        .schema_manager
                        .schema()
                        .resolve_scalar_index(&mut cfg)
                        .is_ok()
                        && cfg.key.is_some();
                    if keyed {
                        self.fill_key_columns(&cfg, true).await.map(|_| {
                            filled.insert(cfg.name);
                        })
                    } else {
                        Ok(())
                    }
                }
                _ => Ok(()),
            };
            if let Err(error) = result {
                failed.push(self.record_unbuilt(name, error).await);
            }
        }
        (filled, failed)
    }

    /// Records that `index` was not built, for a rebuild that goes on with
    /// the label's other indexes: `Stale` where the catalog says it is
    /// `Online` or `Building`.
    #[cfg(feature = "lance-backend")]
    async fn record_unbuilt(&self, index: String, error: anyhow::Error) -> FailedBuild {
        use uni_common::core::schema::IndexStatus;
        warn!(
            index = %index,
            error = %format!("{error:#}"),
            "could not build the index; going on with the label's others"
        );
        let trusted = self.schema_manager.get_index(&index).is_some_and(|idx| {
            matches!(
                idx.metadata().status,
                IndexStatus::Online | IndexStatus::Building
            )
        });
        if trusted {
            let recorded = match self
                .schema_manager
                .update_index_metadata(&index, |meta| meta.status = IndexStatus::Stale)
            {
                Ok(()) => self.schema_manager.save().await,
                Err(e) => Err(e),
            };
            if let Err(e) = recorded {
                warn!(index = %index, error = %e, "could not record the index STALE");
            }
        }
        FailedBuild {
            index: Some(index),
            refused: false,
            error,
        }
    }

    /// Phases 2 and 3 of [`Self::rebuild_indexes_for_label`]: the label's
    /// default indexes, then every declared index on it except `skip`, none
    /// of them rewriting the table. A keyed index named in `filled` has just
    /// had its key filled ([`Fill::Filled`]); any other build that would need
    /// a rewrite is left as it is ([`Fill::Never`]).
    ///
    /// `all_kinds` also rebuilds uni's own inverted and sparse indexes, which
    /// live outside the table; a single index's rewrite does not touch them.
    ///
    /// Returns every index it could not build. It goes on past each: the
    /// table may just have been rewritten, which dropped them all.
    #[cfg(feature = "lance-backend")]
    async fn restore_label_indexes(
        &self,
        label: &str,
        filled: &HashSet<String>,
        skip: &HashSet<String>,
        all_kinds: bool,
        kinds: IndexKinds,
    ) -> Vec<FailedBuild> {
        let (label_id, declared): (Option<u16>, Vec<IndexDefinition>) = {
            let schema = self.schema_manager.schema();
            (
                schema.label_id_by_name(label),
                schema
                    .indexes
                    .iter()
                    .filter(|idx| {
                        idx.label() == label && !skip.contains(idx.name()) && kinds.covers(idx)
                    })
                    .cloned()
                    .collect(),
            )
        };
        let mut failed = Vec::new();
        if let (Some(backend), Some(label_id)) = (self.backend.as_ref(), label_id)
            && let Err(error) = VertexDataset::new(&self.base_uri, label, label_id)
                .ensure_default_indexes(backend.as_ref())
                .await
        {
            warn!(label = %label, error = %error, "could not build the label's default indexes");
            failed.push(FailedBuild {
                index: None,
                refused: false,
                error,
            });
        }
        for index in declared {
            let name = index.name().to_string();
            // `Ok(Some(_))`: the storage engine refused the build, which is
            // recorded.
            let result = match index {
                IndexDefinition::Vector(cfg) => self
                    .create_vector_index_inner(cfg, Fill::Filled)
                    .await
                    .map(|build| build.refused),
                IndexDefinition::Scalar(cfg) => {
                    let fill = if filled.contains(&cfg.name) {
                        Fill::Filled
                    } else {
                        Fill::Never
                    };
                    self.create_scalar_index_inner(cfg, fill)
                        .await
                        .map(|build| build.refused)
                }
                IndexDefinition::FullText(cfg) => self.create_fts_index_inner(cfg, None).await,
                IndexDefinition::JsonFullText(cfg) => self
                    .create_json_fts_index_inner(cfg, Fill::Filled)
                    .await
                    .map(|build| build.refused),
                IndexDefinition::Inverted(cfg) if all_kinds => {
                    self.create_inverted_index(cfg).await.map(|()| None)
                }
                IndexDefinition::Sparse(cfg) if all_kinds => {
                    self.create_sparse_vector_index(cfg).await.map(|()| None)
                }
                IndexDefinition::Inverted(_) | IndexDefinition::Sparse(_) => Ok(None),
                _ => {
                    warn!("Unknown index type encountered during rebuild, skipping");
                    Ok(None)
                }
            };
            match result {
                Ok(None) => {}
                Ok(Some(error)) => failed.push(FailedBuild {
                    index: Some(name),
                    refused: true,
                    error,
                }),
                Err(error) => failed.push(self.record_unbuilt(name, error).await),
            }
        }
        failed
    }

    /// Applies incremental updates to an inverted index.
    ///
    /// Instead of rebuilding the entire index, this method updates only the
    /// changed entries, making it much faster for small mutations. Does nothing
    /// on a fork.
    ///
    /// # Errors
    ///
    /// Returns an error if the index doesn't exist or the update fails.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self, added, removed), level = "info", fields(
        label = %config.label,
        property = %config.property
    ))]
    pub async fn update_inverted_index_incremental(
        &self,
        config: &InvertedIndexConfig,
        added: &HashMap<Vid, Vec<String>>,
        removed: &HashSet<Vid>,
    ) -> Result<()> {
        if self.leaves_postings_alone(&config.name) {
            return Ok(());
        }
        info!(
            added = added.len(),
            removed = removed.len(),
            "Incrementally updating inverted index"
        );

        // Serialize this load-modify-overwrite against a concurrent DDL backfill of the
        // same postings dataset (issue #95).
        let postings_path = InvertedIndex::postings_path(
            &self.base_uri,
            &config.label,
            &config.property,
            self.read_cut.as_ref(),
        );
        let _postings_guard = self.postings_write_guard(&postings_path).await;

        let mut index =
            InvertedIndex::open(&self.base_uri, config.clone(), self.read_cut.clone(), false)
                .await?;
        index.apply_incremental_updates(added, removed).await
    }

    /// Create (and backfill) a scored sparse-vector index. Mirrors
    /// `create_inverted_index`: build from the flushed vertex dataset if it
    /// exists, then register + persist the config. Does nothing on a fork.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self), level = "info")]
    pub async fn create_sparse_vector_index(
        &self,
        mut config: SparseVectorIndexConfig,
    ) -> Result<()> {
        if self.leaves_postings_alone(&config.name) {
            return Ok(());
        }
        let label = &config.label;
        let property = &config.property;
        info!(
            "Creating Sparse Vector Index '{}' on {}.{}",
            config.name, label, property
        );

        let schema = self.schema_manager.schema();
        if schema.resolve_label(label).is_none() {
            return Err(anyhow!(
                "Label '{label}' not found{}",
                schema.label_hint(label)
            ));
        }
        check_index_name(&schema, &IndexDefinition::Sparse(config.clone()))?;

        // Serialize this full-rebuild overwrite against a concurrent flush incremental
        // update of the same postings dataset (issue #95).
        let postings_path = SparseVectorIndex::postings_path(
            &self.base_uri,
            label,
            property,
            self.read_cut.as_ref(),
        );
        let _postings_guard = self.postings_write_guard(&postings_path).await;

        let mut index =
            SparseVectorIndex::open(&self.base_uri, config.clone(), self.read_cut.clone(), false)
                .await?;

        // Backfill from the flushed vertex table via the storage backend (the
        // LanceDB-managed table is not at the raw `{base}/vertices_<label>`
        // path a `VertexDataset::open` expects). Mirrors the MUVERA backfill.
        let table = table_names::vertex_table_name(label);
        let outcome = if let Some(backend) = self.backend.as_ref() {
            // Err propagates (a backend fault must surface, not silently build an empty
            // index); Ok(false) is the not-yet-flushed create-before-ingest case.
            if backend.table_exists(&table).await? {
                let batches = newest_live_rows(backend.scan(ScanRequest::all(&table)).await?)?;
                index
                    .build_from_batches(&batches, |n| debug!("Indexed {} sparse docs", n))
                    .await?;
                BuildOutcome::Built
            } else {
                debug!(
                    "Table '{}' not flushed yet; creating empty sparse index (populated on flush)",
                    table
                );
                BuildOutcome::NotAttempted
            }
        } else {
            warn!(
                "No storage backend available; sparse index '{}' left empty (populated on flush)",
                config.name
            );
            BuildOutcome::NotAttempted
        };
        // What this build did, not the status the definition came with: a
        // rebuild of a `Stale` index left it `Stale`.
        let row_count = self.built_row_count(&config.label, outcome).await;
        config.metadata = outcome.into_metadata(row_count);

        self.record_index(IndexDefinition::Sparse(config)).await?;

        Ok(())
    }

    /// Applies incremental updates to a sparse-vector index (load-modify-write,
    /// same semantics as the set-membership inverted index). Does nothing on a
    /// fork.
    #[cfg(feature = "lance-backend")]
    #[instrument(skip(self, added, removed), level = "info", fields(
        label = %config.label,
        property = %config.property
    ))]
    pub async fn update_sparse_vector_index_incremental(
        &self,
        config: &SparseVectorIndexConfig,
        added: &HashMap<Vid, Vec<(u32, f32)>>,
        removed: &HashSet<Vid>,
    ) -> Result<()> {
        if self.leaves_postings_alone(&config.name) {
            return Ok(());
        }
        info!(
            added = added.len(),
            removed = removed.len(),
            "Incrementally updating sparse vector index"
        );
        // Serialize this load-modify-overwrite against a concurrent DDL backfill of the
        // same postings dataset (issue #95).
        let postings_path = SparseVectorIndex::postings_path(
            &self.base_uri,
            &config.label,
            &config.property,
            self.read_cut.as_ref(),
        );
        let _postings_guard = self.postings_write_guard(&postings_path).await;

        let mut index =
            SparseVectorIndex::open(&self.base_uri, config.clone(), self.read_cut.clone(), false)
                .await?;
        index.apply_incremental_updates(added, removed).await
    }

    /// Open a sparse-vector index for querying, given its label + property.
    /// Errors if no `IndexDefinition::Sparse` is registered for that pair.
    #[cfg(feature = "lance-backend")]
    pub async fn sparse_vector_index(
        &self,
        label: &str,
        property: &str,
    ) -> Result<SparseVectorIndex> {
        let schema = self.schema_manager.schema();
        let config = schema
            .indexes
            .iter()
            .find_map(|idx| match idx {
                IndexDefinition::Sparse(cfg) if cfg.label == label && cfg.property == property => {
                    Some(cfg.clone())
                }
                _ => None,
            })
            .ok_or_else(|| anyhow!("No sparse vector index found for {}.{}", label, property))?;
        SparseVectorIndex::open(&self.base_uri, config, self.read_cut.clone(), true).await
    }
}

/// Resolve the `AUTO_SUB_VECTORS` sentinel and fill in `default_refine_factor`.
///
/// Called before an index is built, and on every path that persists a vector
/// index definition, so neither the storage engine nor a stored schema sees the
/// sentinel and every quantized index carries a refine default. A sub-vector
/// count that does not divide the dimension is replaced too: nothing can be
/// built with it. A new declaration that names one is refused before this
/// ([`check_index_declaration`]), so what is replaced was recorded by an earlier
/// release. Idempotent: a count that fits and an already-set
/// `default_refine_factor` are both left alone.
///
/// `dim` is the dimensionality the index is actually built over — for MUVERA
/// that is the derived FDE column's width, not the source column's.
pub fn resolve_vector_index_defaults(
    config: &mut VectorIndexConfig,
    dim: Option<usize>,
    fde_dim: Option<usize>,
) {
    fn resolve_type(t: &mut VectorIndexType, dim: Option<usize>, fde_dim: Option<usize>) {
        match t {
            VectorIndexType::IvfPq {
                num_sub_vectors, ..
            }
            | VectorIndexType::HnswPq {
                num_sub_vectors, ..
            } => {
                if !sub_vectors_fit(*num_sub_vectors, dim) {
                    *num_sub_vectors = default_sub_vectors(dim);
                }
            }
            // The inner ANN is built over the derived FDE column, whose width
            // the caller resolves via `fde_spec_for_config` and passes in as
            // `fde_dim` — it is not the source column's width.
            VectorIndexType::Muvera { inner, .. } => {
                // Inside MUVERA the FDE width *is* the dim the inner index sees.
                resolve_type(inner, fde_dim, fde_dim);
            }
            _ => {}
        }
    }
    resolve_type(&mut config.index_type, dim, fde_dim);
    if config.default_refine_factor.is_none() {
        let effective_dim = match &config.index_type {
            VectorIndexType::Muvera { .. } => fde_dim,
            _ => dim,
        };
        config.default_refine_factor = default_refine_factor(&config.index_type, effective_dim);
    }
}

/// Whether PQ can split `dim` components into `count` sub-vectors. Any count
/// but the `AUTO_SUB_VECTORS` sentinel, 0, does while the dimension is unknown.
fn sub_vectors_fit(count: u32, dim: Option<usize>) -> bool {
    count != AUTO_SUB_VECTORS && dim.is_none_or(|dim| dim.is_multiple_of(count as usize))
}

/// [`resolve_vector_index_defaults`] over the widths `schema` declares.
pub fn resolve_declared_vector_index(
    schema: &uni_common::core::schema::Schema,
    config: &mut VectorIndexConfig,
) {
    let dim = index_build_dim(schema, config);
    let fde_dim = fde_build_dim(schema, config);
    resolve_vector_index_defaults(config, dim, fde_dim);
}

/// The width of a MUVERA index's derived column, over which its inner index is
/// built; `None` for any other index.
fn fde_build_dim(
    schema: &uni_common::core::schema::Schema,
    config: &VectorIndexConfig,
) -> Option<usize> {
    crate::storage::muvera_index::fde_spec_for_config(schema, config)
        .map(|spec| spec.params.fde_dim())
}

/// The column the ANN artifact of `config` is built over.
#[cfg(feature = "lance-backend")]
fn ann_column(config: &VectorIndexConfig) -> String {
    match &config.index_type {
        VectorIndexType::Muvera { .. } => {
            crate::storage::muvera_index::fde_derived_column(&config.name)
        }
        _ => config.property.clone(),
    }
}

/// How many vectors PQ needs to train its codebooks: one for each code. `None`
/// for an index type without PQ.
#[cfg(feature = "lance-backend")]
fn pq_training_rows(index_type: &VectorIndexType) -> Option<u64> {
    match index_type {
        VectorIndexType::IvfPq {
            bits_per_subvector, ..
        } => 1u64.checked_shl(u32::from(*bits_per_subvector)),
        // Built with the default of 8 bits.
        VectorIndexType::HnswPq { .. } => Some(1 << 8),
        VectorIndexType::Muvera { inner, .. } => pq_training_rows(inner),
        _ => None,
    }
}

/// Whether searches on the column of `config` compare every row by design,
/// because no ANN backend compares its values by its metric: L1 anywhere, and
/// anything but cosine on a multi-vector column. The index then has no artifact
/// and is complete without one. A MUVERA index has one whatever its metric: it is
/// built over the derived column with the dot metric.
#[cfg(feature = "lance-backend")]
fn searched_exactly(schema: &uni_common::core::schema::Schema, config: &VectorIndexConfig) -> bool {
    if matches!(config.index_type, VectorIndexType::Muvera { .. }) {
        return false;
    }
    match config.metric {
        DistanceMetric::L1 => true,
        DistanceMetric::Cosine => false,
        _ => crate::runtime::embed_caps::is_multivector_property(
            schema,
            &config.label,
            &config.property,
        ),
    }
}

/// Refuses an index declaration its build would refuse for a reason the
/// schema alone decides.
///
/// Every declaration path calls this on the schema the index is declared in,
/// before that schema is published: `SchemaBuilder::apply`, the
/// `uni.schema.createIndex` / `createLabel` procedures, and each
/// `IndexManager::create_*` build. A refusal found only by the build, after
/// the catalog had been published, left the batch's labels behind and the
/// index recorded `ONLINE` with no artifact on disk.
///
/// Checks: the label is declared; the name is free or the index's own; a vector
/// index is on a declared `VECTOR(N)` property with `N > 0`, its metric and
/// algorithm have an ANN backend (an L1 index needs none: it is searched
/// exactly), its PQ sub-vectors divide the dimension, an IVF_RQ index's
/// dimension is a multiple of 8, and the property's name is none the build uses
/// itself; a full-text index's analyzer is valid; the properties can take the
/// index, and a vector index's has none already.
///
/// # Errors
///
/// Names the index, what is wrong and what to declare instead.
#[cfg(feature = "lance-backend")]
pub fn check_index_declaration(
    schema: &uni_common::core::schema::Schema,
    def: &IndexDefinition,
) -> Result<()> {
    let label = def.label();
    if schema.resolve_label(label).is_none() {
        return Err(anyhow!(
            "index '{}': label '{label}' is not declared; declare the label before its index{}",
            def.name(),
            schema.label_hint(label)
        ));
    }
    check_index_name(schema, def)?;
    match def {
        IndexDefinition::Vector(config) => check_vector_declaration(schema, config),
        IndexDefinition::FullText(config) => crate::backend::fts_analyzer::to_inverted_params(
            &config.tokenizer,
            config.with_positions,
        )
        .map(|_| ())
        .map_err(|e| {
            anyhow!(
                "Invalid tokenizer/analyzer config for FTS index '{}': {}",
                config.name,
                e
            )
        }),
        _ => Ok(()),
    }?;
    // Last: what is wrong with the index itself says more than that the
    // property has one already.
    check_index_properties(schema, def)
}

/// Refuses the name of another index, or one kept for the storage engine's own.
///
/// Before anything is built: the storage engine replaces an index by name, so a
/// build that only the catalog refused had already taken the artifact of the
/// index that held the name, or made one that failed every later flush.
#[cfg(feature = "lance-backend")]
fn check_index_name(
    schema: &uni_common::core::schema::Schema,
    def: &IndexDefinition,
) -> Result<()> {
    match schema.index_name_clash(def) {
        Some(clash) => Err(anyhow!("Cannot create index '{}': {clash}", def.name())),
        None => Ok(()),
    }
}

/// Refuses a new index over properties it cannot be built on or that have one
/// already ([`Schema::new_index_refusal`](uni_common::core::schema::Schema::new_index_refusal)).
///
/// One the catalog records is let through: a rebuild, a flush and the open of
/// an existing store build it again.
#[cfg(feature = "lance-backend")]
fn check_index_properties(
    schema: &uni_common::core::schema::Schema,
    def: &IndexDefinition,
) -> Result<()> {
    match schema.new_index_refusal(def) {
        Some(reason) => Err(anyhow!("Cannot create index '{}': {reason}", def.name())),
        None => Ok(()),
    }
}

/// The vector part of [`check_index_declaration`].
#[cfg(feature = "lance-backend")]
fn check_vector_declaration(
    schema: &uni_common::core::schema::Schema,
    config: &VectorIndexConfig,
) -> Result<()> {
    let dim = match index_build_dim(schema, config) {
        Some(dim) if dim > 0 => dim,
        Some(_) => {
            return Err(anyhow!(
                "vector index '{}': {}.{} is declared VECTOR with no dimension; \
                 declare it as VECTOR(N), for example VECTOR(384)",
                config.name,
                config.label,
                config.property
            ));
        }
        None => {
            return Err(anyhow!(
                "vector index '{}': {}.{} is not a declared VECTOR(N) property; declare \
                 the property as VECTOR(N) (or a list of VECTOR(N) for a multi-vector \
                 index) before indexing it",
                config.name,
                config.label,
                config.property
            ));
        }
    };
    // A MUVERA index builds its inner index over the derived FDE column with
    // the dot metric; any other is built as declared. L1 has no ANN backend
    // and is searched exactly, so it needs no physical index.
    let (metric, index_type, width) = match &config.index_type {
        VectorIndexType::Muvera { inner, .. } => (
            DistanceMetric::Dot,
            (**inner).clone(),
            fde_build_dim(schema, config),
        ),
        other => (config.metric.clone(), other.clone(), Some(dim)),
    };
    if matches!(metric, DistanceMetric::L1) {
        return Ok(());
    }
    to_backend_vector_params(metric, &index_type)
        .and_then(|params| {
            crate::backend::lance::check_vector_column(&params.kind, &ann_column(config))
        })
        .map_err(|e| anyhow!("vector index '{}': {e}", config.name))?;
    if matches!(index_type, VectorIndexType::IvfRq { .. })
        && let Some(width) = width
        && !width.is_multiple_of(8)
    {
        return Err(anyhow!(
            "vector index '{}': an ivf_rq index needs a dimension that is a multiple of 8, and \
             {}.{} has {width}; use another type, for example ivf_sq",
            config.name,
            config.label,
            config.property
        ));
    }
    // Named by the declaration, the count is used or refused. The sentinel for
    // "not named" is resolved to one that divides the dimension.
    if let VectorIndexType::IvfPq {
        num_sub_vectors, ..
    }
    | VectorIndexType::HnswPq {
        num_sub_vectors, ..
    } = &index_type
        && *num_sub_vectors != AUTO_SUB_VECTORS
        && !sub_vectors_fit(*num_sub_vectors, width)
    {
        return Err(anyhow!(
            "Vector index '{}': PQ num_sub_vectors ({}) must divide the embedding dimension ({}); \
             leave it out to have one chosen",
            config.name,
            num_sub_vectors,
            width.unwrap_or(dim)
        ));
    }
    Ok(())
}

/// Dimensionality the index is built over, from the schema's declared type.
pub fn index_build_dim(
    schema: &uni_common::core::schema::Schema,
    config: &VectorIndexConfig,
) -> Option<usize> {
    schema
        .properties
        .get(&config.label)
        .and_then(|props| props.get(&config.property))
        .and_then(|meta| crate::storage::muvera_index::resolve_vector_dim(&meta.r#type))
}

/// An Arrow column of key values of the declared key column type `ty`.
#[cfg(feature = "lance-backend")]
fn key_column_array(
    ty: &uni_common::DataType,
    values: Vec<Option<crate::storage::index_keys::KeyValue>>,
) -> Result<arrow_array::ArrayRef> {
    use crate::storage::index_keys::KeyValue;
    Ok(match ty {
        uni_common::DataType::Int64 => Arc::new(arrow_array::Int64Array::from(
            values
                .into_iter()
                .map(|v| match v {
                    Some(KeyValue::Int(i)) => Some(i),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        uni_common::DataType::Float64 => Arc::new(arrow_array::Float64Array::from(
            values
                .into_iter()
                .map(|v| match v {
                    Some(KeyValue::Float(f)) => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        uni_common::DataType::String => Arc::new(arrow_array::StringArray::from(
            values
                .into_iter()
                .map(|v| match v {
                    Some(KeyValue::Str(s)) => Some(s),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        other => return Err(anyhow!("no key column of type {other:?}")),
    })
}

/// Prepares `def` to be recorded before it is built: an inverted or a sparse
/// index as `Building`.
///
/// Dropping one leaves its postings, a table named after the label and the
/// property, and a later index would read them, without the rows written in
/// between. `Building` keeps the planner off an inverted index until its build
/// has replaced them, and has the next open build either one after a crash. The
/// parts of the other kinds are cleared instead
/// ([`IndexManager::clear_leftovers`]).
#[cfg(feature = "lance-backend")]
pub fn mark_unbuilt(def: &mut IndexDefinition) {
    if matches!(
        def,
        IndexDefinition::Inverted(_) | IndexDefinition::Sparse(_)
    ) {
        def.metadata_mut().status = uni_common::core::schema::IndexStatus::Building;
    }
}

/// The storage engine's indexes that a vector, full-text or JSON full-text
/// index is built as in the table of its label: `(column, name)`. Empty for the
/// other kinds.
#[cfg(feature = "lance-backend")]
fn table_parts(def: &IndexDefinition) -> Vec<(String, String)> {
    match def {
        IndexDefinition::Vector(config) => vec![(ann_column(config), config.name.clone())],
        IndexDefinition::FullText(config) => config
            .physical_indexes()
            .into_iter()
            .map(|(property, name)| (property.to_string(), name))
            .collect(),
        IndexDefinition::JsonFullText(config) => {
            vec![(config.derived_column(), config.name.clone())]
        }
        _ => Vec::new(),
    }
}

/// Whether `stored` has the index `name` on `column`. The name alone may be
/// that of a dropped index on another column.
#[cfg(feature = "lance-backend")]
fn is_stored(stored: &[crate::backend::types::IndexInfo], column: &str, name: &str) -> bool {
    stored
        .iter()
        .any(|index| index.name == name && index.columns.iter().any(|c| c == column))
}

/// Whether `stored` is on a column the engine indexes itself in every table.
#[cfg(feature = "lance-backend")]
fn is_on_engine_column(stored: &crate::backend::types::IndexInfo) -> bool {
    let is_engine = |column: &String| matches!(column.as_str(), "_vid" | "_uid" | "ext_id");
    stored.columns.iter().any(is_engine)
}

/// Drops the index `name` of `table` if it is on another column than `column`:
/// a dropped index of the name left it, and the storage engine builds none over
/// it.
#[cfg(feature = "lance-backend")]
async fn drop_misplaced(
    backend: &dyn StorageBackend,
    table: &str,
    name: &str,
    column: &str,
) -> Result<()> {
    let stored = backend.list_indexes(table).await?;
    let misplaced = stored.iter().any(|index| {
        index.name == name
            && !index.columns.iter().any(|c| c == column)
            && !is_on_engine_column(index)
    });
    if misplaced {
        info!("dropping index '{name}' of '{table}', which is not on '{column}'");
        backend.drop_index(table, name).await?;
    }
    Ok(())
}

/// The error of the statement that asked for an index the storage engine
/// refused to build, with `cause` as its source. `how` says what happens
/// without the index.
#[cfg(feature = "lance-backend")]
fn refused_build(
    kind: &str,
    name: &str,
    label: &str,
    properties: &[&str],
    how: &str,
    cause: anyhow::Error,
) -> anyhow::Error {
    let what = format!(
        "{kind} index '{name}' on {label}.{} could not be built and is recorded STALE; {how} \
         every row until a rebuild succeeds: {cause:#}",
        properties.join(", ")
    );
    cause.context(what)
}

/// [`refused_build`] of a scalar index, if there is a cause.
#[cfg(feature = "lance-backend")]
fn refused_scalar(
    config: &ScalarIndexConfig,
    cause: Option<anyhow::Error>,
) -> Option<anyhow::Error> {
    let on: Vec<&str> = config.properties.iter().map(String::as_str).collect();
    cause.map(|e| {
        refused_build(
            "scalar",
            &config.name,
            &config.label,
            &on,
            "lookups read",
            e,
        )
    })
}

/// Whether `a` and `b` are the same catalog index: kind, name and label, and
/// for a scalar index its properties (an index name names one index).
fn same_index(a: &IndexDefinition, b: &IndexDefinition) -> bool {
    if std::mem::discriminant(a) != std::mem::discriminant(b)
        || a.name() != b.name()
        || a.label() != b.label()
    {
        return false;
    }
    match (a, b) {
        (IndexDefinition::Scalar(x), IndexDefinition::Scalar(y)) => x.properties == y.properties,
        _ => true,
    }
}

#[cfg(all(test, feature = "lance-backend"))]
mod postings_tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, BooleanArray, RecordBatch, UInt64Array};

    use super::newest_live_rows;

    fn rows(rows: &[(u64, u64, bool)]) -> RecordBatch {
        let vids: UInt64Array = rows.iter().map(|r| Some(r.0)).collect();
        let versions: UInt64Array = rows.iter().map(|r| Some(r.1)).collect();
        let deleted: BooleanArray = rows.iter().map(|r| Some(r.2)).collect();
        RecordBatch::try_from_iter([
            ("_vid", Arc::new(vids) as ArrayRef),
            ("_version", Arc::new(versions) as ArrayRef),
            ("_deleted", Arc::new(deleted) as ArrayRef),
        ])
        .expect("three columns of one length")
    }

    /// 1 was updated, in another batch, 2 deleted, 3 written once and 4
    /// written again after it was deleted.
    #[test]
    fn an_index_is_built_over_the_newest_live_row_of_each_vertex() {
        let batches = vec![
            rows(&[(1, 1, false), (2, 1, false), (3, 1, false), (4, 1, false)]),
            rows(&[(1, 2, false), (2, 2, true), (4, 2, true), (4, 3, false)]),
        ];
        let kept = newest_live_rows(batches).expect("the columns are there");
        assert_eq!(
            kept,
            [
                rows(&[(3, 1, false)]),
                rows(&[(1, 2, false), (4, 3, false)])
            ]
        );
    }
}
