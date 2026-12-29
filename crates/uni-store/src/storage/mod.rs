// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

pub mod adjacency;
pub mod adjacency_budget;
pub mod adjacency_manager;
pub mod adjacency_overlay;
pub mod arrow_convert;
pub mod bulk_gate;
pub mod cardinality;
pub mod compaction;
pub mod csr;
pub mod declared_values;
pub mod delta;
pub mod direction;
#[cfg(feature = "lance-backend")]
pub mod edge;
#[cfg(feature = "lance-backend")]
pub mod index;
pub mod index_datasets;
pub mod index_keys;
pub mod index_manager;
pub mod index_rebuild;
#[cfg(feature = "lance-backend")]
pub mod inverted_index;
#[cfg(feature = "lance-backend")]
pub mod json_index;
pub mod main_edge;
pub mod main_vertex;
pub mod manager;
pub mod muvera_index;
pub mod property_builder;
pub mod property_change;
pub mod read_cut;
#[cfg(feature = "lance-backend")]
mod repairs;
pub mod resilient_store;
mod row_standing;
pub mod schema_evolution;
pub mod shadow_csr;
#[cfg(feature = "lance-backend")]
pub mod sparse_index;
pub mod store_state;
pub mod value_codec;
pub mod vertex;
pub mod vid_labels;

use crate::backend::types::FilterExpr;

/// Record a default index that could not be built.
///
/// These builds are deliberately fail-open, and should stay that way: a missing
/// index makes queries slower, not wrong, and refusing the write that triggered
/// it would turn a degraded index into a failed insert. What was wrong is that
/// the consequence was unrecorded — four sites logged a `warn!` and one
/// (`UidIndex::ensure_uid_hex_index`) discarded the error with `.ok()` and no
/// log at all, so a store could end up with **no index** and nothing anywhere
/// said so. The symptom is a full scan where a lookup was planned, which reads
/// as "the database is slow" rather than as a failure (#233, Tier 2).
///
/// A `warn!` is greppable in a log nobody kept. The counter makes it countable,
/// which is the same trade the two deliberate Tier 1 fail-open sites took.
///
/// One place rather than five, so a caller cannot log without counting.
pub fn record_default_index_failure(table: &str, column: &str, err: &dyn std::fmt::Display) {
    metrics::counter!(
        "uni_default_index_build_failures_total",
        "table" => table.to_string(),
        "column" => column.to_string(),
    )
    .increment(1);
    log::warn!(
        "failed to create the default `{column}` index on `{table}`: {err}.          Queries filtering on it will fall back to a full scan."
    );
}

/// Conjoin the snapshot-isolation version bound onto a scan `filter`.
///
/// When `version` is `Some(hwm)`, restricts the scan to rows at or below the
/// high water mark; `None` leaves the filter unchanged (global visibility).
/// This bound is SSI/OCC-critical and must be applied identically across all
/// snapshot reads — conjoining structured nodes is what guarantees that, where
/// the previous `push_str(" AND …")` would have mis-bound against any body
/// carrying a top-level `OR`.
///
/// Shared by the vertex- and edge-side main-table readers. It lived in
/// `main_vertex` alone while the edge side had no bound at all, which is how
/// the two drifted: L0 and the delta tier gated edge reads by version, the L1
/// main-table fallback did not.
///
/// Also excludes the versions of bulk loads whose publish is in flight (see
/// [`bulk_gate`]), which `version` carries alongside the ceiling.
pub(crate) fn with_version_bound(
    filter: FilterExpr,
    version: &bulk_gate::RowVisibility,
) -> FilterExpr {
    version.bound(filter)
}

pub use adjacency::AdjacencyDataset;
pub use adjacency_manager::AdjacencyManager;
pub use csr::CompressedSparseRow;
pub use delta::DeltaDataset;
pub use direction::Direction;
#[cfg(feature = "lance-backend")]
pub use edge::EdgeDataset;
#[cfg(feature = "lance-backend")]
pub use index::UidIndex;
pub use index_manager::{IndexKinds, IndexManager, IndexRebuildStatus, IndexRebuildTask};
pub use index_rebuild::IndexRebuildManager;
#[cfg(feature = "lance-backend")]
pub use inverted_index::InvertedIndex;
pub use main_edge::{EdgeRecord, EndpointSide, MainEdgeDataset};
pub use main_vertex::MainVertexDataset;
pub use manager::StorageManager;
pub use resilient_store::ResilientObjectStore;
pub use vertex::VertexDataset;
pub use vid_labels::{EidTypeIndex, VidLabelsIndex};

/// Whether an entity's row replaces the best one read so far.
///
/// Both are `(_version, _deleted)`. The higher version wins, and a tombstone
/// wins a tie against a live row: scans return rows in no set order, so
/// "the last row read" would answer either way for the same data.
fn supersedes(row: (u64, bool), best: (u64, bool)) -> bool {
    row.0 > best.0 || (row.0 == best.0 && (row.1 || !best.1))
}

/// Where a vertex row stands among the rows of its vertex: the greatest holds.
///
/// Every row is a whole row, so one of them answers for the vertex. The newer
/// version wins and a tombstone wins a tie, as in [`supersedes`]. No writer is
/// known to store two live rows of a vertex at one version; if a store has
/// them, the content UID decides, because the order of a scan must not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RowRank {
    // Compared in this order.
    version: u64,
    deleted: bool,
    uid: Option<[u8; 32]>,
}

/// The columns of a label table's batch that rank its rows.
struct RankedRows<'a> {
    vids: &'a arrow_array::UInt64Array,
    versions: &'a arrow_array::UInt64Array,
    deleted: &'a arrow_array::BooleanArray,
    uids: &'a arrow_array::FixedSizeBinaryArray,
}

impl<'a> RankedRows<'a> {
    /// # Errors
    ///
    /// Returns an error if `batch` lacks one of the columns, or has it with
    /// another type.
    fn new(batch: &'a arrow_array::RecordBatch) -> anyhow::Result<Self> {
        fn column<'a, T: 'static>(
            batch: &'a arrow_array::RecordBatch,
            name: &str,
        ) -> anyhow::Result<&'a T> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<T>())
                .ok_or_else(|| anyhow::anyhow!("a vertex table has no usable `{name}` column"))
        }
        Ok(Self {
            vids: column(batch, "_vid")?,
            versions: column(batch, "_version")?,
            deleted: column(batch, "_deleted")?,
            uids: column(batch, "_uid")?,
        })
    }

    fn vid(&self, row: usize) -> uni_common::core::id::Vid {
        uni_common::core::id::Vid::new(self.vids.value(row))
    }

    /// # Errors
    ///
    /// Returns an error if the row's content UID is not 32 bytes long.
    fn rank(&self, row: usize) -> anyhow::Result<RowRank> {
        use arrow_array::Array;
        let uid = if self.uids.is_null(row) {
            None
        } else {
            Some(self.uids.value(row).try_into()?)
        };
        Ok(RowRank {
            version: self.versions.value(row),
            deleted: !self.deleted.is_null(row) && self.deleted.value(row),
            uid,
        })
    }
}
