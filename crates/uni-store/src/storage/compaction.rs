// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::storage::delta::{ENTRY_SIZE_ESTIMATE, L1Entry, Op};
use crate::storage::manager::StorageManager;
use anyhow::{Result, anyhow};
use arrow_array::Array;
use arrow_array::builder::{ListBuilder, UInt64Builder};
use arrow_array::{
    LargeBinaryArray, ListArray, RecordBatch, TimestampNanosecondArray, UInt64Array,
};
use metrics;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{error, info, instrument};
use uni_common::core::id::{Eid, Vid};
use uni_common::core::schema::DataType;
use uni_common::{Properties, Value};

pub struct Compactor {
    storage: Arc<StorageManager>,
}

impl Compactor {
    pub fn new(storage: Arc<StorageManager>) -> Self {
        Self { storage }
    }

    /// Runs a full semantic pass: vertex dedup, CRDT merge, delta folding.
    ///
    /// Waits for the directory's compaction lock first, so a pass started here
    /// (for example by `VACUUM`) never overlaps another instance's pass over
    /// the same directory. See [`CompactionDirLock`].
    ///
    /// # Errors
    ///
    /// Returns [`CompactionCancelled`] when the manager's compaction token is
    /// cancelled, before or during the pass; every safe point leaves the store
    /// consistent. Also fails when the lock file cannot be opened. Per-label
    /// and per-direction failures are logged and skipped, as before.
    #[instrument(skip(self), level = "info")]
    pub async fn compact_all(&self) -> Result<SemanticCompactionReport> {
        let _dir_lock = self.storage.lock_compaction_dir().await?;
        self.compact_all_locked().await
    }

    /// [`Self::compact_all`] for a caller that already holds the directory's
    /// compaction lock.
    pub(crate) async fn compact_all_locked(&self) -> Result<SemanticCompactionReport> {
        // Never while a bulk load is being published: its rows are hidden
        // from readers by `_version`, and folding its deltas into L2 adjacency
        // (whose rows carry this pass's version) would expose them part way.
        // Bulk publishes wait for this pass in turn. Polled rather than
        // queued: a queued writer on the lock would hold up every new bulk
        // publish behind a load whose background re-drive keeps failing.
        let _bulk_exclusion = loop {
            if let Some(guard) = self.storage.bulk_gate().try_exclusive() {
                break guard;
            }
            self.safe_point("compaction::safe-point::waiting-for-bulk-publish")?;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let start = std::time::Instant::now();
        let schema = self.storage.schema_manager().schema();
        let mut report = SemanticCompactionReport::default();

        // Compaction rewrites tables and drops superseded rows, so every cached
        // row count is now wrong (#260). Invalidated up front rather than at the
        // end: the loop below deliberately continues past a per-label failure,
        // so a partial run must still leave no stale count behind, and a count
        // taken *during* compaction would be stale the moment its table is
        // replaced.
        self.storage.cardinality().invalidate_all();

        // Compact Vertices
        for label in schema.labels.keys() {
            self.safe_point("compaction::safe-point::before-label")?;
            info!("Compacting vertices for label {}", label);
            match self.compact_vertices(label).await {
                Ok(v) if v.ran => {
                    report.vertex_passes += 1;
                    report.crdt_merges += v.crdt_merges;
                }
                Ok(_) => {}
                Err(e) if is_compaction_cancelled(&e) => return Err(e),
                Err(e) => error!("Failed to compact vertices for {}: {}", label, e),
            }

            // Crash window: some labels' vertex tables have been replaced and
            // the rest have not, and no adjacency has been compacted at all
            // (that phase runs after this loop). A vertex carrying two labels
            // therefore lives in one compacted table and one uncompacted table
            // simultaneously.
            //
            // Recovery duty: both label anchors must agree about it. The
            // tombstone fan-out writes a tombstone into EVERY label's table, and
            // this pass physically drops tombstones — so one anchor can lose the
            // evidence of a delete while the other keeps it, and
            // `find_props_by_vid` takes a global best version across all of the
            // vid's labels.
            //
            // `schema.labels` is a map, so which label this fires after is not
            // defined. Assertions must hold whichever one ran.
            fail::fail_point!("compaction::between-labels");
        }

        // Compact Edges
        for (edge_type, meta) in &schema.edge_types {
            // Outgoing: src_labels
            for label in &meta.src_labels {
                self.safe_point("compaction::safe-point::before-adjacency")?;
                info!("Compacting adjacency {} -> {} (fwd)", label, edge_type);
                match self.compact_adjacency(edge_type, label, "fwd").await {
                    Ok(info) => report.adjacency.push(info),
                    Err(e) if is_compaction_cancelled(&e) => return Err(e),
                    Err(e) => {
                        error!(
                            "Failed to compact adjacency {} -> {}: {}",
                            label, edge_type, e
                        );
                    }
                }
            }

            // Crash window: for this edge type, `adj_..._fwd` is merged AND its
            // deltas are cleared, while `adj_..._bwd` and its deltas are
            // untouched. The two directions therefore disagree about every edge
            // deleted since the last compaction.
            //
            // Recovery duty: reads must still agree in both directions — the
            // bwd side resolves through its intact L1 overlay — and the next
            // compaction must converge them. Nothing in this loop ties the two
            // directions together, so the agreement is a claim about the read
            // path's delta overlay, not about compaction.
            fail::fail_point!("compaction::between-fwd-and-bwd");

            // Incoming: dst_labels
            for label in &meta.dst_labels {
                self.safe_point("compaction::safe-point::before-adjacency")?;
                info!("Compacting adjacency {} <- {} (bwd)", label, edge_type);
                match self.compact_adjacency(edge_type, label, "bwd").await {
                    Ok(info) => report.adjacency.push(info),
                    Err(e) if is_compaction_cancelled(&e) => return Err(e),
                    Err(e) => {
                        error!(
                            "Failed to compact adjacency {} <- {}: {}",
                            label, edge_type, e
                        );
                    }
                }
            }
        }

        metrics::counter!("uni_compaction_runs_total").increment(1);
        metrics::histogram!("uni_compaction_duration_seconds")
            .record(start.elapsed().as_secs_f64());

        Ok(report)
    }

    #[instrument(skip(self), fields(rows_processed, duration_ms), level = "info")]
    pub async fn compact_vertices(&self, label: &str) -> Result<VertexCompactionReport> {
        let start = std::time::Instant::now();
        let mut crdt_merges = 0usize;
        let schema_manager = self.storage.schema_manager();
        let schema = schema_manager.schema();

        let label_props = schema
            .properties
            .get(label)
            .ok_or_else(|| anyhow!("Label not found"))?;

        // Identify CRDT properties
        let crdt_props: HashSet<String> = label_props
            .iter()
            .filter(|(_, meta)| matches!(meta.r#type, DataType::Crdt(_)))
            .map(|(name, _)| name.clone())
            .collect();

        let dataset = self.storage.vertex_dataset(label)?;
        let backend = self.storage.head_backend();
        let table_name = dataset.table_name();

        // A lookup that fails is an error, not "no data".
        if !backend.table_exists(&table_name).await? {
            info!("No vertex data to compact for label '{}'", label);
            // `ran: false` — nothing was measured, as distinct from a pass that
            // ran and merged no CRDT properties.
            return Ok(VertexCompactionReport::default());
        }

        // In-memory compaction for now (MVP).
        // For large datasets, this needs to be streaming/chunked with external sort.
        // Current approach: Read ALL, merge in map, write NEW.
        // TODO(perf): This accumulates ALL vertices in memory, causing OOM for large
        // labels (millions of vertices). Refactor to use streaming merge-sort with
        // constant memory usage (e.g., external sort or Lance fragment-by-fragment merge).

        let row_count = backend.count_rows(&table_name, None).await?;
        crate::storage::delta::check_oom_guard(
            row_count,
            self.storage.config.max_compaction_rows,
            label,
            "vertices",
        )?;

        info!(
            label = %label,
            row_count,
            estimated_bytes = row_count * 200,
            "Starting vertex compaction"
        );

        // Serialize the whole read → merge → OVERWRITE against concurrent flushes.
        // The flush path takes the same per-table lock in
        // `merge_insert_batch_with_lance_conflict_retry`; without it, an unguarded
        // `AddDataMode::Overwrite` below would silently discard rows a flush
        // appended in the window between this scan and the overwrite commit.
        let write_guard = backend.lock_table_for_write(&table_name).await;

        use crate::backend::types::ScanRequest;
        let scanned: Vec<RecordBatch> = backend.scan(ScanRequest::all(&table_name)).await?;
        // Rows above the oldest version an in-flight reader is pinned at are
        // kept as they are; only the rows at or below it are merged. A reader
        // pinned at `p` needs each vertex's newest row at or below `p`, which
        // the merge would otherwise have replaced by the newest row overall,
        // stamped above `p` (or dropped, for a vertex deleted since).
        let mut merge = self.storage.begin_compaction_merge(false);
        let (batches, kept) = split_at_floor(scanned, merge.floor())?;
        // Rows merged per vertex: a vertex with one merged row loses no
        // history, so only those with more set the merge's horizon.
        let mut merged_rows: HashMap<Vid, usize> = HashMap::new();

        // Vid -> (Properties, Deleted)
        let mut vertex_state: HashMap<Vid, (Properties, bool)> = HashMap::new();
        let mut vertex_versions: HashMap<Vid, u64> = HashMap::new();
        let mut vertex_labels: HashMap<Vid, Vec<String>> = HashMap::new();
        let mut created_at: HashMap<Vid, i64> = HashMap::new();
        let mut updated_at: HashMap<Vid, i64> = HashMap::new();
        // A CRDT's value in each row, null where the row has none, and the
        // latest deletion.
        let mut crdt_rows: HashMap<(Vid, String), Vec<(u64, Value)>> = HashMap::new();
        let mut tombstones: HashMap<Vid, u64> = HashMap::new();

        let mut rows_processed = 0;

        for batch in batches {
            rows_processed += batch.num_rows();
            let vid_col = batch
                .column_by_name("_vid")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let ver_col = batch
                .column_by_name("_version")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let del_col = batch
                .column_by_name("_deleted")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::BooleanArray>()
                .unwrap();

            // Read _labels column (List<Utf8>) if present
            let labels_col = batch
                .column_by_name("_labels")
                .and_then(|c| c.as_any().downcast_ref::<arrow_array::ListArray>());

            // `ext_id` and `overflow_json` are on the reserved-property list, so
            // they can NEVER appear in `label_props` — the schema-driven rebuild
            // below is structurally incapable of seeing them. Read them from
            // their physical columns and put them back into the property map, so
            // `build_record_batch_with_timestamps` re-derives `ext_id`, `_uid`
            // and `overflow_json` from the same inputs the flush path used.
            let overflow_col = batch
                .column_by_name("overflow_json")
                .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>());
            // Timestamps are metadata rather than properties, so they are
            // carried in side maps and handed to the batch builder directly.
            let created_col = batch
                .column_by_name("_created_at")
                .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>());
            let updated_col = batch
                .column_by_name("_updated_at")
                .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>());

            for i in 0..batch.num_rows() {
                let vid = Vid::from(vid_col.value(i));
                let version = ver_col.value(i);
                let deleted = del_col.value(i);
                *merged_rows.entry(vid).or_insert(0) += 1;

                // Extract labels from the _labels column (keep latest version's labels)
                if let Some(list_arr) = labels_col
                    && version >= *vertex_versions.entry(vid).or_insert(0)
                {
                    let labels = crate::storage::arrow_convert::labels_from_list_array(list_arr, i);
                    if !labels.is_empty() {
                        vertex_labels.insert(vid, labels);
                    }
                }

                let current_entry = vertex_state
                    .entry(vid)
                    .or_insert((Properties::new(), false));
                let current_version = vertex_versions.entry(vid).or_insert(0);

                // If this row is newer than what we've seen (or same), we apply logic.
                // Wait, if we process unordered, we need to be careful.
                // For CRDTs, we MERGE regardless of version (commutative).
                // For LWW, we take MAX version.

                // If it's a deletion, and it's newer, it wins.
                if deleted {
                    if version >= *current_version {
                        current_entry.1 = true;
                        current_entry.0.clear(); // Clear properties on delete
                        *current_version = version;
                    }
                    let deleted_at = tombstones.entry(vid).or_insert(version);
                    *deleted_at = version.max(*deleted_at);
                    continue;
                }

                // It's an update/insert
                // Extract props and track NULLs (property removals)
                let mut row_props = Properties::new();
                let mut null_props = Vec::new(); // Track explicitly NULL properties
                for (name, meta) in label_props {
                    // A derived column is re-derived by the batch build below;
                    // carried here it would be hashed into the content UID.
                    if uni_common::core::schema::is_derived_property_name(name) {
                        continue;
                    }
                    if let Some(col) = batch.column_by_name(name) {
                        if col.is_null(i) {
                            // Property was explicitly removed (set to NULL)
                            null_props.push(name.clone());
                        } else {
                            let val = crate::storage::value_codec::decode_column_value(
                                col.as_ref(),
                                &meta.r#type,
                                i,
                                crate::storage::value_codec::CrdtDecodeMode::Strict,
                            )?;
                            row_props.insert(name.clone(), val);
                        }
                    }
                }

                // Restore the reserved columns the loop above cannot reach.
                crate::storage::property_builder::restore_ext_id_column(&batch, i, &mut row_props);
                if let Some(col) = overflow_col
                    && !col.is_null(i)
                    && let Value::Map(overflow) =
                        uni_common::cypher_value_codec::decode(col.value(i))?
                {
                    // Schemaless properties merge exactly like declared ones;
                    // `build_overflow_json_column` re-splits them on the way out.
                    crate::storage::property_builder::merge_overflow_into(&mut row_props, overflow);
                }

                // `_created_at` is the earliest we have seen for this vid and
                // `_updated_at` the latest: rows arrive unordered, so taking the
                // row's own value would depend on scan order.
                if let Some(col) = created_col
                    && !col.is_null(i)
                {
                    created_at
                        .entry(vid)
                        .and_modify(|existing| *existing = (*existing).min(col.value(i)))
                        .or_insert(col.value(i));
                }
                if let Some(col) = updated_col
                    && !col.is_null(i)
                {
                    updated_at
                        .entry(vid)
                        .and_modify(|existing| *existing = (*existing).max(col.value(i)))
                        .or_insert(col.value(i));
                }

                // Set aside: they merge in version order, below.
                for name in &crdt_props {
                    crdt_rows
                        .entry((vid, name.clone()))
                        .or_default()
                        .push((version, row_props.remove(name).unwrap_or(Value::Null)));
                }
                Self::merge_row_into_state(
                    row_props,
                    null_props,
                    version,
                    current_entry,
                    current_version,
                );
            }
        }

        let registry = self.storage.plugin_registry().map(|a| a.as_ref());
        for ((vid, name), mut rows) in crdt_rows {
            if let Some(deleted_at) = tombstones.get(&vid) {
                rows.retain(|(version, _)| version > deleted_at);
            }
            let (merged, merges) = Self::fold_crdt_rows(rows, registry)?;
            crdt_merges += merges;
            if !merged.is_null()
                && let Some((props, _)) = vertex_state.get_mut(&vid)
            {
                props.insert(name, merged);
            }
        }

        // Convert state to RecordBatch and write OVERWRITE
        let mut valid_vertices = Vec::new();
        let mut valid_versions = Vec::new();
        let mut valid_deleted = Vec::new(); // Should be all false if we filter out tombstones?
        // Or we keep tombstones if they are recent?
        // Compaction usually removes tombstones.

        for (vid, (props, deleted)) in vertex_state {
            if !deleted {
                let labels = vertex_labels.remove(&vid).unwrap_or_default();
                valid_vertices.push((vid, labels, props));
                valid_versions.push(vertex_versions[&vid]);
                valid_deleted.push(false);
            }
        }

        let kept_rows: usize = kept.iter().map(RecordBatch::num_rows).sum();
        if !valid_vertices.is_empty() || kept_rows > 0 {
            let merged = dataset.build_record_batch_with_timestamps(
                &valid_vertices,
                &valid_deleted,
                &valid_versions,
                &schema,
                Some(&created_at),
                Some(&updated_at),
            )?;
            let batch = append_kept_rows(merged, &kept)?;
            let merged_through = merged_rows
                .iter()
                .filter(|(_, rows)| **rows > 1)
                .filter_map(|(vid, _)| vertex_versions.get(vid).copied())
                .max()
                .unwrap_or(0);
            merge
                .record(self.storage.snapshot_manager(), merged_through)
                .await?;
            // Safe point: nothing has been written yet, so a cancelled pass
            // leaves the table exactly as it was.
            self.safe_point("compaction::safe-point::before-vertex-replace")?;
            dataset
                .replace(self.storage.head_backend(), batch, &schema)
                .await?;
            // The rows are replaced; what follows only builds indexes over
            // them. Released here because the rebuild of a JSON full-text or
            // MUVERA index re-derives its column under this same lock, which
            // deadlocked the pass on any label carrying one.
            drop(write_guard);

            // `replace` goes through `replace_table_atomic`, which is
            // `WriteMode::Overwrite`, and Lance drops every index on the dataset
            // when it overwrites. Nothing else puts them back: `optimize_indices`
            // runs only on the *other* compaction path (`optimize_table`, via
            // Lance's `compact_files`), and by the time it runs there is no index
            // left to optimize.
            //
            // The effect is silent and permanent. uni's own schema still reports
            // `status: Online` with the original `last_built_at`, because the
            // status is truthful about the build and nothing notices a later
            // write removed the artifact — so every query on this label falls
            // back to a full scan for the life of the store. On the LDBC SF1
            // fixture that is all six Person indexes gone after the first
            // background compaction tick, and all fourteen queries reporting
            // `index_scans=0` against indexes that are present on disk but
            // absent from Lance's manifest (#247).
            // Both kinds, because the overwrite took both: the ones uni creates
            // for its own read paths (`_vid` and friends), invisible to
            // `schema.indexes`, and the ones the user declared. Rebuilding only
            // the declared set leaves the table partially indexed — measured:
            // 4 indexes before the overwrite, 1 after a declared-only rebuild.
            // The batch above already filled every registered key column and
            // JSON full-text text, so the restore rewrites the table only for a
            // MUVERA FDE: a rewrite in the middle of it would drop the indexes
            // restored before it.
            #[cfg(not(feature = "lance-backend"))]
            dataset
                .ensure_default_indexes(self.storage.head_backend())
                .await?;

            #[cfg(feature = "lance-backend")]
            if let Err(e) = self
                .storage
                .index_manager()
                .restore_indexes_after_compaction(label)
                .await
            {
                // Fail the compaction rather than leave the table silently
                // unindexed: the rows are already replaced and correct, so the
                // data is fine, but reporting success here is what made this
                // invisible for as long as it was.
                return Err(anyhow::anyhow!(
                    "vertex compaction replaced '{label}' but could not rebuild its indexes, \
                     which the overwrite dropped: {e}"
                ));
            }
        }

        // Crash window: the per-label table has been replaced with the merged,
        // tombstone-free row set, while `main_vertices` still holds the original
        // rows INCLUDING the `_deleted = true` tombstones. The two tables
        // disagree by construction until the next compaction.
        //
        // Recovery duty: a vertex deleted before the crash must stay deleted —
        // the surviving main-table row must not resurrect it — and a survivor
        // must keep every property, including the reserved columns this pass
        // reconstructs.
        fail::fail_point!("compaction::after-vertex-replace");

        let duration = start.elapsed();
        let rows_reclaimed = rows_processed as u64 - valid_vertices.len() as u64;
        metrics::counter!("uni_compaction_rows_reclaimed_total", "type" => "vertex")
            .increment(rows_reclaimed);

        tracing::Span::current().record("rows_processed", rows_processed);
        tracing::Span::current().record("duration_ms", duration.as_millis());
        info!(
            rows = rows_processed,
            duration_ms = duration.as_millis(),
            "Vertex compaction completed"
        );

        metrics::histogram!("uni_compaction_duration_seconds", "type" => "vertex")
            .record(duration.as_secs_f64());

        Ok(VertexCompactionReport {
            ran: true,
            rows_processed,
            crdt_merges,
        })
    }

    fn merge_crdt_values(
        a: &Value,
        b: &Value,
        registry: Option<&uni_plugin::PluginRegistry>,
    ) -> Result<Value> {
        if a.is_null() {
            return Ok(b.clone());
        }
        if b.is_null() {
            return Ok(a.clone());
        }
        let a_json: serde_json::Value = a.clone().into();
        let b_json: serde_json::Value = b.clone().into();
        let mut crdt_a = uni_crdt::decode(&a_json)?.into_inner();
        let crdt_b = uni_crdt::decode(&b_json)?.into_inner();
        // Operand order: self=existing (a), other=new (b). Preserve — a custom
        // provider's merge may be non-commutative.
        match registry {
            Some(reg) => crdt_a
                .merge_via_registry(&crdt_b, reg)
                .map_err(|e| anyhow::anyhow!("{e}"))?,
            None => crdt_a
                .try_merge(&crdt_b)
                .map_err(|e| anyhow::anyhow!("{e}"))?,
        }
        Ok(Value::from(serde_json::to_value(crdt_a)?))
    }

    /// The value a CRDT has after all its `(version, value)` rows, and how many
    /// values went into it.
    ///
    /// Values join across versions, back to the last row without one: that row
    /// removed the property, and what is older stays removed.
    fn fold_crdt_rows(
        mut rows: Vec<(u64, Value)>,
        registry: Option<&uni_plugin::PluginRegistry>,
    ) -> Result<(Value, usize)> {
        rows.sort_by_key(|(version, value)| (*version, !value.is_null()));
        let mut merged = Value::Null;
        let mut merges = 0;
        for (_, value) in rows {
            if value.is_null() {
                merged = Value::Null;
            } else {
                merged = Self::merge_crdt_values(&merged, &value, registry)?;
                merges += 1;
            }
        }
        Ok((merged, merges))
    }

    /// Lay a row's properties, CRDTs excluded, over the state of its vertex:
    /// the newest version's values stay.
    fn merge_row_into_state(
        row_props: Properties,
        null_props: Vec<String>,
        version: u64,
        current_entry: &mut (Properties, bool),
        current_version: &mut u64,
    ) {
        if version < *current_version {
            return;
        }
        if version > *current_version {
            // Properties the newer version removed.
            for name in &null_props {
                current_entry.0.remove(name);
            }
        }
        *current_version = version;
        current_entry.1 = false;
        current_entry.0.extend(row_props);
    }

    #[instrument(skip(self), fields(delta_count, duration_ms), level = "info")]
    pub async fn compact_adjacency(
        &self,
        edge_type: &str,
        label: &str,
        direction: &str,
    ) -> Result<CompactionInfo> {
        let start = std::time::Instant::now();
        let schema = self.storage.schema_manager().schema();

        // 1. Load all L1 Deltas sorted by key
        let delta_ds = self.storage.delta_dataset(edge_type, direction)?;
        let mut deltas = delta_ds
            .scan_all_backend(self.storage.head_backend(), &schema)
            .await?;
        // Fold only the deltas at or below the oldest version an in-flight
        // reader with a versioned edge tier is pinned at. L2 rows carry no version, so everything folded
        // into L2 is visible at every pin; a delta above the floor stays a
        // delta, read by each pin under its own ceiling.
        let mut merge = self.storage.begin_compaction_merge(true);
        if let Some(floor) = merge.floor() {
            deltas.retain(|entry| entry.version <= floor);
        }

        let delta_count = deltas.len();
        tracing::Span::current().record("delta_count", delta_count);

        if deltas.is_empty() {
            // Nothing to compact, return info anyway
            return Ok(CompactionInfo {
                edge_type: edge_type.to_string(),
                direction: direction.to_string(),
            });
        }

        // Group deltas by src_vid (if fwd) or dst_vid (if bwd)
        // We'll use a HashMap for now since we loaded all into memory.
        // Value is list of ops for that vertex.
        let mut delta_map: HashMap<Vid, Vec<L1Entry>> = HashMap::new();
        for entry in &deltas {
            let key = if direction == "fwd" {
                entry.src_vid
            } else {
                entry.dst_vid
            };
            delta_map.entry(key).or_default().push(entry.clone());
        }

        // Sort each VID's ops by version to ensure correct ordering
        // This guarantees Delete(v=2) beats Insert(v=1) regardless of scan order
        for ops in delta_map.values_mut() {
            ops.sort_by_key(|e| e.version);
        }

        // 2. Open L2 Adjacency stream
        let adj_ds = self
            .storage
            .adjacency_dataset(edge_type, label, direction)?;

        // We need to write a NEW version.
        // Strategy:
        // - Read L2 batch by batch.
        // - For each row (vertex), check if we have deltas.
        // - Apply deltas.
        // - Write to new batch.
        // - Track which vertices from deltas we've processed.
        // - After L2 stream ends, process remaining "new" vertices from deltas.

        // Output Builders
        let mut src_vid_builder = UInt64Builder::new();
        let mut neighbors_builder = ListBuilder::new(UInt64Builder::new());
        let mut edge_ids_builder = ListBuilder::new(UInt64Builder::new());

        let mut processed_vids = HashSet::new();

        // Try to read from backend (canonical storage)
        let backend = self.storage.head_backend();
        let adj_table_name = adj_ds.table_name();
        // The merged output replaces the whole table and the merged deltas are
        // then deleted, so a lookup that fails must stop the pass: read as "no
        // table", it dropped every edge already folded into L2.
        if backend.table_exists(&adj_table_name).await.map_err(|e| {
            e.context(format!(
                "compaction: checking for `{adj_table_name}` failed"
            ))
        })? {
            let adj_row_count = backend.count_rows(&adj_table_name, None).await?;
            crate::storage::delta::check_oom_guard(
                adj_row_count,
                self.storage.config.max_compaction_rows,
                &format!("{}_{}", edge_type, label),
                direction,
            )?;

            info!(
                edge_type = %edge_type,
                label = %label,
                direction = %direction,
                adj_row_count,
                delta_count,
                estimated_bytes = adj_row_count * 100 + delta_count * ENTRY_SIZE_ESTIMATE,
                "Starting adjacency compaction"
            );

            use crate::backend::types::ScanRequest;
            let batches: Vec<RecordBatch> = backend.scan(ScanRequest::all(&adj_table_name)).await?;

            for batch in batches {
                let src_col = batch
                    .column_by_name("src_vid")
                    .ok_or(anyhow!("Missing src_vid"))?
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or(anyhow!("Invalid src_vid"))?;
                let neighbors_col = batch
                    .column_by_name("neighbors")
                    .ok_or(anyhow!("Missing neighbors"))?
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or(anyhow!("Invalid neighbors"))?;
                let edge_ids_col = batch
                    .column_by_name("edge_ids")
                    .ok_or(anyhow!("Missing edge_ids"))?
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or(anyhow!("Invalid edge_ids"))?;

                for i in 0..batch.num_rows() {
                    let vid = Vid::from(src_col.value(i));
                    processed_vids.insert(vid);

                    // Reconstruct current adjacency list
                    let n_list = neighbors_col.value(i);
                    let n_array = n_list.as_any().downcast_ref::<UInt64Array>().unwrap();
                    let e_list = edge_ids_col.value(i);
                    let e_array = e_list.as_any().downcast_ref::<UInt64Array>().unwrap();

                    let mut current_edges: HashMap<Eid, Vid> = HashMap::new();
                    for j in 0..n_array.len() {
                        current_edges
                            .insert(Eid::from(e_array.value(j)), Vid::from(n_array.value(j)));
                    }

                    if let Some(ops) = delta_map.get(&vid) {
                        apply_deltas_to_edges(&mut current_edges, ops, direction);
                    }

                    append_edges_to_builders(
                        vid,
                        &current_edges,
                        &mut src_vid_builder,
                        &mut neighbors_builder,
                        &mut edge_ids_builder,
                    );
                }
            }
        }

        // Process new vertices (in deltas but not in L2)
        for (vid, ops) in delta_map {
            if processed_vids.contains(&vid) {
                continue;
            }

            let mut current_edges: HashMap<Eid, Vid> = HashMap::new();
            apply_deltas_to_edges(&mut current_edges, &ops, direction);

            append_edges_to_builders(
                vid,
                &current_edges,
                &mut src_vid_builder,
                &mut neighbors_builder,
                &mut edge_ids_builder,
            );
        }

        // Final Flush — always replace L2, even when the compacted output is
        // empty. If every edge for this (edge_type, direction) was deleted the
        // builders are empty; skipping the replace here would leave the stale
        // pre-delete L2 rows intact while the tombstone-clear below erases the
        // Delta L1 deletes, resurrecting the deleted edges on the next read.
        // Writing the (possibly empty) batch overwrites L2 to match the deltas.
        {
            let src_arr = Arc::new(src_vid_builder.finish());
            let neighbors_arr = Arc::new(neighbors_builder.finish());
            let edge_ids_arr = Arc::new(edge_ids_builder.finish());

            let schema = adj_ds.get_arrow_schema();
            let batch = RecordBatch::try_new(schema, vec![src_arr, neighbors_arr, edge_ids_arr])?;

            // Replace the table with compacted data
            // Safe point: L2 and the deltas are both untouched, so a cancelled
            // pass leaves the deltas authoritative over the old L2.
            self.safe_point("compaction::safe-point::before-adj-replace")?;
            // Every folded delta is visible at every version from here on.
            let folded_through = deltas.iter().map(|e| e.version).max().unwrap_or(0);
            merge
                .record(self.storage.snapshot_manager(), folded_through)
                .await?;
            adj_ds.replace(self.storage.head_backend(), batch).await?;
        }

        // Crash window: L2 `adj_{et}_{dir}` has been fully overwritten with
        // merge(L2, deltas), but `delta_{et}_{dir}` still holds every merged row
        // at `_version <= clear_hwm`. This is the only genuine write-then-delete
        // window in the compaction path.
        //
        // Recovery duty: none — the redo must be a no-op. Re-applying the same
        // deltas onto an already-merged L2 is safe only because
        // `apply_deltas_to_edges` is a per-op HashMap insert/remove. That is a
        // property of the merge, not a protocol guarantee, so it is asserted
        // rather than assumed.
        fail::fail_point!("compaction::after-adj-replace-before-delta-clear");

        // CRITICAL: Clear Delta L1 after compaction
        // Topology ops from Delta L1 are now incorporated into L2 adjacency.
        // Edge properties survive in main_edges (dual-written during flush).
        // Clearing Delta L1 prevents stale topology data from being read.
        if !deltas.is_empty() {
            info!(
                "Clearing Delta L1 for edge_type={} direction={} after compaction (incorporated {} ops)",
                edge_type,
                direction,
                deltas.len()
            );

            // Invariant: Every EID in Delta L1 must have a corresponding entry in
            // main_edges, because Writer::flush_to_l1 performs a dual-write.
            // Tests that create delta entries directly (for schema/overflow testing)
            // must not call compact_adjacency without also populating main_edges.
            #[cfg(debug_assertions)]
            {
                use crate::storage::main_edge::MainEdgeDataset;

                let delta_eids: std::collections::HashSet<Eid> =
                    deltas.iter().map(|e| e.eid).collect();

                for eid in delta_eids {
                    // A per-EID scan is slow; do not hold a cancelled pass
                    // here. The safe point below then stops it.
                    if self.storage.compaction_cancel_token().is_cancelled() {
                        break;
                    }
                    // An I/O failure is not evidence that the EID is missing:
                    // report it as what it is instead of tripping the assertion.
                    let main_edge_exists =
                        MainEdgeDataset::exists_by_eid(self.storage.head_backend(), eid)
                            .await
                            .map_err(|e| {
                                e.context(format!(
                                    "could not check main_edges for EID {} before \
                                     clearing Delta L1",
                                    eid.as_u64()
                                ))
                            })?;

                    debug_assert!(
                        main_edge_exists,
                        "EID {} from Delta L1 not found in main_edges after compaction. \
                        This indicates edge properties were not dual-written during flush.",
                        eid.as_u64()
                    );
                }
            }

            // Safe point: the window above. L2 already holds merge(L2, deltas)
            // and the deltas are still present; re-applying them is a no-op,
            // so stopping here costs only the redo on the next pass.
            self.safe_point("compaction::safe-point::before-delta-clear")?;

            // Clear ONLY the deltas we actually merged into L2 — those at or
            // below the high-water-mark captured from the rows read at the top
            // of this function. A concurrent flush that appended new deltas
            // inside the read→clear window stamped them with a strictly higher
            // `_version`, so the predicate-delete leaves them intact to be
            // reprocessed next compaction. This replaces the old unconditional
            // empty-batch wipe, whose only guard was an instantaneous
            // `flush_in_progress` check that a flush starting AND finishing in
            // the window slipped past — silently wiping its rows. (review H11)
            let clear_hwm = deltas.iter().map(|e| e.version).max().unwrap_or(0);
            let delta_ds = self.storage.delta_dataset(edge_type, direction)?;
            delta_ds
                .delete_up_to_version(self.storage.head_backend(), clear_hwm)
                .await?;
        }

        let duration = start.elapsed();
        tracing::Span::current().record("duration_ms", duration.as_millis());
        info!(
            delta_count,
            duration_ms = duration.as_millis(),
            "Adjacency compaction completed"
        );

        metrics::histogram!("uni_compaction_duration_seconds", "type" => "adjacency")
            .record(duration.as_secs_f64());

        Ok(CompactionInfo {
            edge_type: edge_type.to_string(),
            direction: direction.to_string(),
        })
    }
}

impl Compactor {
    /// Stops the pass if the manager's compaction token was cancelled.
    ///
    /// Every call site is a point where the store is consistent on disk, so
    /// returning here is equivalent to a crash at that point, which the
    /// recovery suite covers. The fail point lets tests cancel at exactly
    /// this call.
    fn safe_point(&self, at: &'static str) -> Result<()> {
        fail::fail_point!(at);
        if self.storage.compaction_cancel_token().is_cancelled() {
            info!(at, "compaction cancelled at a safe point");
            return Err(anyhow::Error::new(CompactionCancelled { at }));
        }
        Ok(())
    }
}

/// A compaction pass stopped at a safe point because it was cancelled.
///
/// Returned when the owning database shuts down mid-pass. The store is
/// consistent; the remaining work is redone by the next pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionCancelled {
    /// Name of the safe point the pass stopped at.
    pub at: &'static str,
}

impl std::fmt::Display for CompactionCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "compaction cancelled at {}", self.at)
    }
}

impl std::error::Error for CompactionCancelled {}

/// Whether `e` is, or wraps, a [`CompactionCancelled`].
#[must_use]
pub fn is_compaction_cancelled(e: &anyhow::Error) -> bool {
    e.downcast_ref::<CompactionCancelled>().is_some()
}

/// Exclusive, cross-instance claim on compacting one database directory.
///
/// `CompactionGuard` is per `StorageManager`, so it cannot see a second
/// instance over the same directory. Dropping a database and reopening the
/// path at once (or two handles opened on one path) let two semantic passes
/// overwrite each other's tables: measured as an overlap in every drop-and-
/// reopen with an in-flight pass, with the live instance then answering a
/// reverse traversal with no rows. This claim is an OS file lock (`flock` on
/// Unix) on `compaction.lock` in the storage root, so it excludes other
/// handles in this process and other processes alike, and the OS releases it
/// if the holder dies. Remote stores have no such lock and are not covered.
#[derive(Debug)]
pub struct CompactionDirLock {
    _file: std::fs::File,
}

impl CompactionDirLock {
    /// Name of the lock file inside the storage root.
    pub const FILE_NAME: &'static str = "compaction.lock";

    /// Takes the lock on `root` without waiting.
    ///
    /// Returns `Ok(None)` when another handle holds it.
    ///
    /// # Errors
    ///
    /// Fails when the lock file cannot be created or the lock call fails for
    /// a reason other than contention.
    pub fn try_acquire(root: &std::path::Path) -> Result<Option<Self>> {
        let path = root.join(Self::FILE_NAME);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| anyhow!("cannot open compaction lock {}: {e}", path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(anyhow!(
                "cannot lock compaction lock {}: {e}",
                path.display()
            )),
        }
    }
}

/// Apply delta operations to an edge map, returning the resolved neighbor for the direction.
/// Splits scanned vertex rows into those at or below `floor` (merged by
/// compaction) and those above it (kept as they are). No floor merges every
/// row.
fn split_at_floor(
    batches: Vec<RecordBatch>,
    floor: Option<u64>,
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    let Some(floor) = floor else {
        return Ok((batches, Vec::new()));
    };
    let mut merged = Vec::with_capacity(batches.len());
    let mut kept = Vec::new();
    for batch in batches {
        let versions = batch
            .column_by_name("_version")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| anyhow!("vertex compaction: missing _version column"))?;
        let at_or_below: arrow_array::BooleanArray = versions
            .iter()
            .map(|v| Some(v.unwrap_or(0) <= floor))
            .collect();
        let above = arrow::compute::not(&at_or_below)?;
        merged.push(arrow::compute::filter_record_batch(&batch, &at_or_below)?);
        let above = arrow::compute::filter_record_batch(&batch, &above)?;
        if above.num_rows() > 0 {
            kept.push(above);
        }
    }
    Ok((merged, kept))
}

/// `merged` followed by the `kept` rows, each projected by column name onto
/// `merged`'s schema (the table's schema as the catalog declares it).
fn append_kept_rows(merged: RecordBatch, kept: &[RecordBatch]) -> Result<RecordBatch> {
    if kept.is_empty() {
        return Ok(merged);
    }
    let schema = merged.schema();
    let mut parts = vec![merged];
    for batch in kept {
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                let column = batch.column_by_name(field.name()).ok_or_else(|| {
                    anyhow!(
                        "vertex compaction: kept row lacks column '{}'",
                        field.name()
                    )
                })?;
                if column.data_type() == field.data_type() {
                    Ok(Arc::clone(column))
                } else {
                    Ok(arrow::compute::cast(column, field.data_type())?)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        parts.push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
    }
    Ok(arrow::compute::concat_batches(&schema, &parts)?)
}

fn apply_deltas_to_edges(current_edges: &mut HashMap<Eid, Vid>, ops: &[L1Entry], direction: &str) {
    for op in ops {
        match op.op {
            Op::Insert => {
                let neighbor = if direction == "fwd" {
                    op.dst_vid
                } else {
                    op.src_vid
                };
                current_edges.insert(op.eid, neighbor);
            }
            Op::Delete => {
                current_edges.remove(&op.eid);
            }
        }
    }
}

/// Write sorted edges from a HashMap into adjacency list builders.
fn append_edges_to_builders(
    vid: Vid,
    current_edges: &HashMap<Eid, Vid>,
    src_vid_builder: &mut UInt64Builder,
    neighbors_builder: &mut ListBuilder<UInt64Builder>,
    edge_ids_builder: &mut ListBuilder<UInt64Builder>,
) {
    if current_edges.is_empty() {
        return;
    }
    src_vid_builder.append_value(vid.as_u64());

    let mut sorted_eids: Vec<_> = current_edges.keys().cloned().collect();
    sorted_eids.sort();

    for eid in sorted_eids {
        let neighbor = current_edges[&eid];
        neighbors_builder.values().append_value(neighbor.as_u64());
        edge_ids_builder.values().append_value(eid.as_u64());
    }
    neighbors_builder.append(true);
    edge_ids_builder.append(true);
}

/// Information returned by adjacency compaction about what was compacted.
/// Used to coordinate in-memory CSR re-warm after storage compaction.
#[derive(Debug, Clone)]
pub struct CompactionInfo {
    pub edge_type: String,
    pub direction: String,
}

/// What one vertex-label semantic compaction pass did.
///
/// Deliberately a plain struct rather than `Option<usize>`: `Option` is
/// `#[must_use]`, and a dozen callers invoke `compact_vertices(..).await?;` in
/// statement position, which would all break under `-D warnings` for no gain.
#[derive(Debug, Clone, Copy, Default)]
pub struct VertexCompactionReport {
    /// Whether the pass ran at all. `false` means the label had no table, so
    /// nothing was measured — a `crdt_merges` of `0` only means "no merges
    /// happened" when this is `true`.
    pub ran: bool,
    /// Rows read during the pass.
    pub rows_processed: usize,
    /// CRDT value merges performed.
    pub crdt_merges: usize,
}

/// What a full semantic (tier-2) compaction pass did.
#[derive(Debug, Clone, Default)]
pub struct SemanticCompactionReport {
    /// Adjacency compactions performed — the unchanged payload its consumers
    /// use to re-warm the in-memory CSR.
    pub adjacency: Vec<CompactionInfo>,
    /// Vertex passes that actually ran. The denominator for `crdt_merges`.
    pub vertex_passes: usize,
    /// CRDT value merges across every vertex pass.
    pub crdt_merges: usize,
}

#[cfg(test)]
mod ws_d_crdt_tests {
    //! WS-D (P0.4): the compaction merge path must route CRDT merges through
    //! the plugin registry (previously it called native `try_merge` directly).
    //! These exercise `Compactor::merge_crdt_values` in isolation: with a
    //! registered provider the registry path runs; with `None` it falls back
    //! to native, byte-for-byte. (The full flush→compact integration test that
    //! proves the stamped `StorageManager` registry reaches `compact_vertices`
    //! at runtime is a recommended follow-up.)

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use uni_common::Value;
    use uni_crdt::{Crdt, GCounter};
    use uni_plugin::traits::crdt::{CrdtKind, CrdtKindProvider, CrdtOp, CrdtState, ScalarValue};
    use uni_plugin::{
        Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, PluginRegistry,
    };

    #[derive(Default)]
    struct CountingProvider {
        calls: AtomicUsize,
    }
    impl CrdtKindProvider for CountingProvider {
        fn kind(&self) -> CrdtKind {
            CrdtKind::new("uni-crdt:g-counter")
        }
        fn empty(&self) -> Box<dyn CrdtState> {
            Box::new(St {
                inner: Crdt::GCounter(GCounter::new()),
            })
        }
        fn from_persisted(&self, bytes: &[u8]) -> Result<Box<dyn CrdtState>, FnError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let inner =
                Crdt::from_msgpack(bytes).map_err(|e| FnError::new(0xA01, format!("{e}")))?;
            Ok(Box::new(St { inner }))
        }
    }
    struct St {
        inner: Crdt,
    }
    impl CrdtState for St {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn apply(&mut self, _op: &CrdtOp) -> Result<(), FnError> {
            Ok(())
        }
        fn merge(&mut self, other: &dyn CrdtState) -> Result<(), FnError> {
            let o = other
                .as_any()
                .downcast_ref::<St>()
                .ok_or_else(|| FnError::new(0xA10, "type mismatch"))?;
            self.inner
                .try_merge(&o.inner)
                .map_err(|e| FnError::new(0xA11, format!("{e}")))
        }
        fn value(&self) -> Result<ScalarValue, FnError> {
            Ok(ScalarValue::Utf8(Some(self.inner.type_name().to_owned())))
        }
        fn persist(&self) -> Result<Vec<u8>, FnError> {
            self.inner
                .to_msgpack()
                .map_err(|e| FnError::new(0xA12, format!("{e}")))
        }
    }

    fn gcounter(replica: &str, by: u64) -> Value {
        let mut g = GCounter::new();
        g.increment(replica, by);
        Value::from(serde_json::to_value(Crdt::GCounter(g)).unwrap())
    }

    #[test]
    fn compaction_merge_routes_through_registry() {
        let registry = PluginRegistry::new();
        let provider = Arc::new(CountingProvider::default());
        let caps = CapabilitySet::from_iter_of([Capability::Crdt]);
        let mut r = PluginRegistrar::new(PluginId::new("test.counting"), &caps, &registry);
        r.crdt_kind(
            CrdtKind::new("uni-crdt:g-counter"),
            Arc::clone(&provider) as Arc<dyn CrdtKindProvider>,
        )
        .unwrap();
        r.commit_to_registry().unwrap();

        let a = gcounter("r1", 5); // existing
        let b = gcounter("r2", 7); // new
        let merged = super::Compactor::merge_crdt_values(&a, &b, Some(&registry)).unwrap();

        assert!(
            provider.calls.load(Ordering::SeqCst) > 0,
            "compaction merge must route through the registered provider"
        );
        let crdt: Crdt = serde_json::from_value(merged.into()).unwrap();
        match crdt {
            Crdt::GCounter(g) => assert_eq!(g.value(), 12, "5 + 7 = 12"),
            other => panic!("expected GCounter, got {other:?}"),
        }
    }

    #[test]
    fn compaction_merge_falls_back_to_native_without_registry() {
        let a = gcounter("r1", 3);
        let b = gcounter("r2", 4);
        let merged = super::Compactor::merge_crdt_values(&a, &b, None).unwrap();
        let crdt: Crdt = serde_json::from_value(merged.into()).unwrap();
        match crdt {
            Crdt::GCounter(g) => assert_eq!(g.value(), 7, "3 + 4 = 7 native fallback"),
            other => panic!("expected GCounter, got {other:?}"),
        }
    }
}
