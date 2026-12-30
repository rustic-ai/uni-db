// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Mends at a writable open what earlier releases left wrong in a store.
//!
//! | Repair | What was wrong | When it runs |
//! |---|---|---|
//! | [`StorageManager::refill_staging_labels`] | an open or a compaction deleted the table of a label named `staging` or ending in `_staging` | every open, for these names only |
//! | [`StorageManager::retire_left_labels`] | a vertex that left a label with a property written in the same flush kept a live row in the label's table | until [`StoreMark::LEFT_LABELS_RETIRED`] |
//! | [`StorageManager::rebuild_shared_postings`] | writes on a fork took entries out of primary's postings | until [`StoreMark::POSTINGS_REBUILT`], if the store ever had a fork |
//! | [`StorageManager::register_missing_uids`] | bulk-loaded vertices were not in the UID index | until [`StoreMark::STORED_UIDS_REGISTERED`] |
//!
//! They run in this order, after the log is replayed and before the store
//! serves. Each may be repeated: a crash in between leaves the later marks out,
//! and what a repair wrote without publishing it the next open undoes. The first
//! has no mark, because an older release deletes the table at its open and may
//! save no manifest that shows it.

// Rust guideline compliant

use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use futures::TryStreamExt;
use uni_common::UniError;
use uni_common::core::id::Vid;
use uni_common::core::schema::{IndexDefinition, StoreMark};

use crate::backend::table_names;
use crate::backend::types::{FilterExpr, Scalar, ScanRequest};
use crate::storage::manager::{LABEL_BACKFILL_VID_CHUNK, StorageManager, newest_vertex_labels};
use crate::storage::{RankedRows, RowRank};

/// The live rows of a label table whose vertices do not have the label.
#[derive(Debug, Default)]
struct LeftRows {
    /// The vertices, each with the version of its newest row in the table of
    /// all vertices, at which it no longer has the label.
    retired: Vec<(Vid, u64)>,
    /// How many vertices the table of all vertices does not know, or knows
    /// only by an older row. They stay.
    unexplained: usize,
}

/// Whether a read failed because files of a fork's branch are gone.
fn is_fork_damage(error: &anyhow::Error) -> bool {
    matches!(
        UniError::recover_anyhow(error),
        Some(UniError::ForkDamaged { .. })
    )
}

impl StorageManager {
    /// Whether the latest manifest lacks `mark`. `false` without a manifest:
    /// nothing was ever flushed, and the first manifest has every mark.
    ///
    /// # Errors
    ///
    /// The latest manifest could not be read.
    pub(super) async fn lacks_mark(&self, mark: StoreMark) -> Result<bool> {
        let latest = self.snapshot_manager().load_latest_snapshot().await?;
        Ok(latest.is_some_and(|latest| !mark.is_in(&latest.writer_features)))
    }

    /// Publishes what the finished repair behind `mark` wrote, with the mark.
    ///
    /// # Errors
    ///
    /// The manifest could not be saved or published.
    pub(super) async fn publish_repaired(&self, mark: StoreMark) -> Result<()> {
        // As `publish_cut`: a loose commit on a table that an open flush wrote
        // to is named once that flush is.
        let _one = self.read_cut().publishing().await;
        self.read_cut().wait_for_open_units().await;
        self.snapshot_manager().publish_marked(&[mark]).await?;
        Ok(())
    }

    /// Fills the tables of labels named `staging` or ending in `_staging` again
    /// from the table of all vertices. Returns each label that got rows, with
    /// how many, for the row counts of the manifest.
    ///
    /// Up to 7.0.1 every open took the table `vertices_X_staging` for a copy of
    /// `vertices_X` that a crash had left, and deleted it, as did a compaction
    /// of `X`. Only rows the label table lacks are written, so a label written
    /// to since is mended too, and one that lacks nothing costs a read of its
    /// rows. The indexes of a mended label are built again before it returns.
    ///
    /// The marker of an interrupted backfill records what is under way: a crash
    /// after the rows are published would leave postings without them, which
    /// nothing else notices. So this also finishes an interrupted declaration of
    /// such a label.
    ///
    /// Run at a writable primary open, before the store serves and before
    /// [`Self::recover_label_backfills`]. Does nothing on a fork: rows a fork
    /// itself wrote to a table that was deleted stay lost.
    ///
    /// # Errors
    ///
    /// The marker or a table's version could not be read or written, or the
    /// result not published. Rows that cannot be copied are logged and tried
    /// again at the next open. An index that cannot be built is logged and stays
    /// stale.
    pub async fn refill_staging_labels(&self) -> Result<Vec<(String, usize)>> {
        if self.fork_scope().is_some() {
            return Ok(Vec::new());
        }
        let mut labels: Vec<String> = self
            .schema_manager()
            .schema()
            .labels
            .keys()
            .filter(|label| *label == "staging" || label.ends_with("_staging"))
            .cloned()
            .collect();
        labels.sort_unstable();
        let mut refilled = Vec::new();
        for label in labels {
            let interrupted = self.is_label_backfill_pending(&label).await?;
            let deleted = self.forget_deleted_table(&label).await?;
            // As in `recover_label_backfills`: a stored value that its declared
            // type cannot hold must not leave a store that never opens.
            let copied = match self.copy_declared_label(&label).await {
                Ok(copied) => copied,
                Err(error) => {
                    tracing::error!(
                        label = %label,
                        error = %format!("{error:#}"),
                        "could not fill the table of the label again; vertices missing from it \
                         stay hidden from reads by the label (retried at the next open)"
                    );
                    continue;
                }
            };
            if !interrupted && !deleted && copied.is_none() {
                continue;
            }
            self.mark_label_backfill_pending(&label).await?;
            fail::fail_point!("storage::refill-before-publish");
            self.publish_cut().await?;
            fail::fail_point!("storage::refill-before-indexes");
            if let Err(error) = self.index_manager().rebuild_indexes_for_label(&label).await {
                tracing::warn!(
                    label = %label,
                    error = %format!("{error:#}"),
                    "could not build every index of the label again; rebuild them with \
                     `db.indexes().rebuild(label)`"
                );
            }
            self.publish_cut().await?;
            self.clear_label_backfill_marker(&label).await?;
            let rows = copied.unwrap_or(0);
            tracing::info!(
                label = %label,
                rows,
                "filled the table of the label again, which an earlier release had deleted"
            );
            if rows > 0 {
                refilled.push((label, rows));
            }
        }
        Ok(refilled)
    }

    /// Takes the table of `label` out of the read cut if it was deleted behind
    /// its back, so that the versions of the table made in its place count.
    /// Returns whether it was.
    ///
    /// The open that deleted it told no manifest: the latest still names the
    /// last version of the deleted table, and the new one starts at 1.
    async fn forget_deleted_table(&self, label: &str) -> Result<bool> {
        let table = table_names::vertex_table_name(label);
        let named = self
            .read_cut()
            .view()
            .and_then(|view| view.tables.get(&table).copied());
        let Some(named) = named else {
            return Ok(false);
        };
        let newest = self.head_backend().get_table_version(&table).await?;
        if newest.is_some_and(|newest| newest >= named) {
            return Ok(false);
        }
        self.read_cut().forget(&table);
        if let Some(newest) = newest {
            self.read_cut().record(&table, newest);
        }
        Ok(true)
    }

    /// Runs the repairs that a store needs once, those of its label tables and
    /// of its postings. `had_forks` says whether the store ever had a fork.
    ///
    /// Run at a writable primary open, before the store serves. Does nothing on
    /// a fork, which has [`Self::repair_fork_rows`].
    ///
    /// # Errors
    ///
    /// The store could not be read, written or published.
    pub async fn repair_stored_rows(&self, had_forks: bool) -> Result<()> {
        if self.fork_scope().is_some() {
            return Ok(());
        }
        if self.lacks_mark(StoreMark::LEFT_LABELS_RETIRED).await? {
            self.retire_left_labels().await?;
            self.publish_repaired(StoreMark::LEFT_LABELS_RETIRED)
                .await?;
        }
        fail::fail_point!("storage::repair-after-left-labels");
        if self.lacks_mark(StoreMark::POSTINGS_REBUILT).await? {
            let rebuilt = !had_forks || self.rebuild_shared_postings().await?;
            fail::fail_point!("storage::repair-after-postings");
            if rebuilt {
                self.publish_repaired(StoreMark::POSTINGS_REBUILT).await?;
            } else {
                self.publish_cut().await?;
            }
        }
        Ok(())
    }

    /// [`Self::retire_left_labels`] for a fork, whose branches hold the rows
    /// primary had when it was made, and those it wrote itself.
    ///
    /// The fork's own latest manifest says whether it is needed, or the one the
    /// fork was made from (`parent_snapshot`) while the fork has none. Without
    /// its own there is nothing to record the repair in, so it is repeated at
    /// each open until the fork flushes.
    ///
    /// Run at a writable open of the fork, before it serves.
    ///
    /// # Errors
    ///
    /// The fork could not be read or written.
    pub async fn repair_fork_rows(&self, parent_snapshot: &str) -> Result<()> {
        if self.fork_scope().is_none() {
            return Ok(());
        }
        let mark = StoreMark::LEFT_LABELS_RETIRED;
        let snapshots = self.snapshot_manager();
        let own = snapshots.load_latest_snapshot().await?;
        let recorded = own.is_some();
        let source = match own {
            Some(own) => Some(own),
            // Not there: a fork of a fork that had flushed, or of a store that
            // had not. Looked at rather than trusted.
            None => snapshots.load_snapshot_if_present(parent_snapshot).await?,
        };
        if source.is_some_and(|source| mark.is_in(&source.writer_features)) {
            return Ok(());
        }
        self.retire_left_labels().await?;
        if recorded {
            snapshots.publish_marked(&[mark]).await?;
        }
        Ok(())
    }

    /// Writes the tombstones that a flush up to 7.0.1 left out: for each live
    /// row of a declared label's table whose vertex has left the label or was
    /// deleted. Returns how many it wrote.
    ///
    /// The table of all vertices was always right, so it decides. A tombstone
    /// gets the version of the vertex's newest row there and is taken out of the
    /// postings, as the flush would have done. A row that table cannot explain,
    /// because it lacks the vertex or knows it by an older row only, is left and
    /// reported. The caller publishes the result.
    ///
    /// # Errors
    ///
    /// A table could not be read or written, or postings not updated. A table of
    /// which a fork has lost files is passed over with a warning.
    pub async fn retire_left_labels(&self) -> Result<usize> {
        let schema = self.schema_manager().schema();
        let mut labels: Vec<&String> = schema.labels.keys().collect();
        labels.sort_unstable();
        let (mut retired, mut unexplained) = (0, 0);
        for label in labels {
            let left = match self.left_rows_of(label).await {
                Ok(left) => left,
                // Nothing to mend, and nothing that a later open would find. The
                // fork's other tables still read; a read of this one says so.
                Err(error) if is_fork_damage(&error) => {
                    tracing::warn!(
                        label = %label,
                        error = %format!("{error:#}"),
                        "the fork's table of the label has lost files; it was left as it is"
                    );
                    continue;
                }
                Err(error) => return Err(error),
            };
            unexplained += left.unexplained;
            if left.retired.is_empty() {
                continue;
            }
            retired += left.retired.len();
            let rows: Vec<(Vid, Vec<String>, uni_common::Properties)> = left
                .retired
                .iter()
                .map(|(vid, _)| (*vid, vec![label.clone()], uni_common::Properties::new()))
                .collect();
            let versions: Vec<u64> = left.retired.iter().map(|(_, version)| *version).collect();
            let table = self.vertex_dataset(label)?;
            let batch = table.build_record_batch_with_timestamps(
                &rows,
                &vec![true; rows.len()],
                &versions,
                &schema,
                None,
                None,
            )?;
            table
                .write_batch(self.head_backend(), batch, &schema)
                .await?;
            let gone: HashSet<Vid> = left.retired.iter().map(|(vid, _)| *vid).collect();
            self.take_out_of_postings(label, &gone).await?;
            self.invalidate_table_cache(label);
            self.cardinality().invalidate_all();
        }
        tracing::info!(
            retired,
            unexplained,
            "looked for rows of vertices under labels they have left"
        );
        if unexplained > 0 {
            tracing::warn!(
                unexplained,
                "label tables hold live rows that the table of all vertices does not explain; \
                 they were left as they are"
            );
        }
        Ok(retired)
    }

    /// The live rows in the table of `label` whose vertices do not have it.
    async fn left_rows_of(&self, label: &str) -> Result<LeftRows> {
        let backend = self.head_backend();
        let table = table_names::vertex_table_name(label);
        let mut left = LeftRows::default();
        if !backend.table_exists(&table).await? {
            return Ok(left);
        }
        let request = ScanRequest::all(&table).with_columns(vec![
            "_vid".to_string(),
            "_uid".to_string(),
            "_version".to_string(),
            "_deleted".to_string(),
        ]);
        let mut newest: HashMap<Vid, RowRank> = HashMap::new();
        let mut stream = backend.scan_stream(request).await?;
        while let Some(batch) = stream.try_next().await? {
            let rows = RankedRows::new(&batch).with_context(|| table.clone())?;
            for row in 0..batch.num_rows() {
                let rank = rows.rank(row).with_context(|| table.clone())?;
                newest
                    .entry(rows.vid(row))
                    .and_modify(|best| *best = rank.max(*best))
                    .or_insert(rank);
            }
        }
        // The labels in memory are those of the table of all vertices, and
        // spare reading it for the vertices that have the label.
        let mut suspects: Vec<(Vid, u64)> = {
            let index = self.vid_labels_index();
            let index = index.read();
            newest
                .into_iter()
                .filter(|(vid, row)| !row.deleted && !index.has_label(*vid, label))
                .map(|(vid, row)| (vid, row.version))
                .collect()
        };
        suspects.sort_unstable();
        let all = table_names::main_vertex_table_name();
        for chunk in suspects.chunks(LABEL_BACKFILL_VID_CHUNK) {
            let of_chunk = FilterExpr::one_of(
                "_vid",
                chunk.iter().map(|(vid, _)| Scalar::UInt(vid.as_u64())),
            );
            let request = ScanRequest::all(all)
                .with_filter(of_chunk)
                .with_columns(vec![
                    "_vid".to_string(),
                    "labels".to_string(),
                    "_version".to_string(),
                    "_deleted".to_string(),
                ]);
            let known = newest_vertex_labels(&backend.scan(request).await?)?;
            for (vid, version) in chunk {
                match known.get(vid) {
                    // The labels in memory were behind.
                    Some((_, Some(labels))) if labels.iter().any(|l| l == label) => {}
                    // A tombstone wins over a live row of its version.
                    Some((now, _)) if now >= version => left.retired.push((*vid, *now)),
                    _ => left.unexplained += 1,
                }
            }
        }
        Ok(left)
    }

    /// Takes `gone` out of the postings of `label`'s indexes; a fork has none.
    async fn take_out_of_postings(&self, label: &str, gone: &HashSet<Vid>) -> Result<()> {
        let schema = self.schema_manager().schema();
        let indexes = self.index_manager();
        for index in schema.indexes.iter().filter(|index| index.label() == label) {
            match index {
                IndexDefinition::Inverted(config) => {
                    indexes
                        .update_inverted_index_incremental(config, &HashMap::new(), gone)
                        .await?;
                }
                IndexDefinition::Sparse(config) => {
                    indexes
                        .update_sparse_vector_index_incremental(config, &HashMap::new(), gone)
                        .await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Builds the postings of every inverted and sparse index again from
    /// primary's rows. Returns whether all of them were built.
    ///
    /// Postings have no branches. Up to 7.0.1 the flush, a bulk load, a
    /// compaction and `VACUUM` on a fork wrote them from the fork's rows, and
    /// searches on primary missed vertices from then on. Which entries are
    /// missing shows nowhere but in the rows. The caller publishes the result.
    ///
    /// # Errors
    ///
    /// Whether a label has a table could not be read. An index that cannot be
    /// built is logged, and the others are built.
    pub async fn rebuild_shared_postings(&self) -> Result<bool> {
        let schema = self.schema_manager().schema();
        let indexes = self.index_manager();
        let (mut rebuilt, mut failed) = (0, 0);
        for index in &schema.indexes {
            let label = index.label();
            let table = table_names::vertex_table_name(label);
            if !matches!(
                index,
                IndexDefinition::Inverted(_) | IndexDefinition::Sparse(_)
            ) || schema.resolve_label(label).is_none()
                || !self.head_backend().table_exists(&table).await?
            {
                continue;
            }
            let built = match index {
                IndexDefinition::Inverted(config) => {
                    indexes.create_inverted_index(config.clone()).await
                }
                IndexDefinition::Sparse(config) => {
                    indexes.create_sparse_vector_index(config.clone()).await
                }
                _ => continue,
            };
            match built {
                Ok(()) => rebuilt += 1,
                Err(error) => {
                    failed += 1;
                    tracing::warn!(
                        index = index.name(),
                        label,
                        error = %format!("{error:#}"),
                        "could not build the index again; the next writable open tries again"
                    );
                }
            }
        }
        tracing::info!(
            rebuilt,
            failed,
            "built the inverted and sparse indexes again, which writes on forks may have changed"
        );
        Ok(failed == 0)
    }
}
