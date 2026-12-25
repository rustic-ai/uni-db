// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Query result types and value re-exports.
//!
//! Core value types ([`Value`], [`Node`], [`Edge`], [`Path`]) are defined in
//! `uni_common::value` and re-exported here for backward compatibility.
//! Query-specific types ([`Row`], [`QueryResult`], [`QueryCursor`]) remain here.

use futures::Stream;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use uni_common::core::names::NameKind;
use uni_common::{Result, UniError};

// Re-export core value types from uni-common.
#[doc(inline)]
pub use uni_common::value::{Edge, FromValue, Node, Path, Value};

/// Timing metrics collected during query execution.
///
/// All durations default to zero until the execution pipeline populates them.
#[derive(Debug, Clone, Default)]
pub struct QueryMetrics {
    /// Time spent parsing the query string into an AST.
    pub parse_time: Duration,
    /// Time spent planning (logical plan generation).
    pub plan_time: Duration,
    /// Time spent executing the plan.
    pub exec_time: Duration,
    /// Wall-clock time from query submission to result.
    pub total_time: Duration,
    /// Number of rows returned to the caller.
    pub rows_returned: usize,
    /// Number of rows examined by scans, before filtering and projection.
    pub rows_scanned: usize,
    /// Number of bytes read from storage.
    ///
    /// **Still unpopulated — always 0.** No planned consumer needs it; see the
    /// note on [`Self::cache_hits`].
    pub bytes_read: usize,
    /// Whether the plan was served from cache.
    ///
    /// **Write path only.** The sole assignment site is the transaction
    /// execution path; on the read path (`Session::query`) this is permanently
    /// `false`, because the read plan cache is session-local and reports its hits
    /// on `SessionMetrics::plan_cache_hits` instead. Do not use this to detect a
    /// warm cache on a read — use the session-metrics delta.
    pub plan_cache_hit: bool,
    /// Number of rows served from an L0 buffer (in-memory, unflushed).
    pub l0_reads: usize,
    /// Number of rows served from L1 / Lance storage.
    pub storage_reads: usize,
    /// Number of cache hits during execution.
    ///
    /// **Still unpopulated — always 0.** Kept for shape compatibility. A field
    /// that exists and always reads zero is a trap: anything asserting on it
    /// compiles and silently never fires, so treat this as absent until a
    /// consumer justifies wiring it.
    pub cache_hits: usize,
    /// Number of scans that executed against a fork's Lance branch.
    ///
    /// Counts what *executed*, not what was configured: `BranchedBackend`
    /// resolves a branch per call and falls back to primary for tables the fork
    /// has never written, so a forked session can run a query with this at 0.
    pub branch_scans: u64,
    /// Number of reads that executed against a pinned time-travel snapshot.
    ///
    /// Counts only manifest-pinned snapshot reads, never an ordinary read-write
    /// transaction's version pin.
    pub snapshot_reads: u64,
    /// Number of Lance scans whose *executed* plan reported index work.
    ///
    /// Sourced from Lance's execution-stats callback, which walks the metrics of
    /// the plan it actually ran — so this reflects execution, never the fact
    /// that an index was declared or that a filter was pushed.
    ///
    /// **Nonzero proves an index was searched; zero does not prove one was
    /// not.** Lance's `indices_loaded` counts loads *from storage* and does not
    /// fire for an index already in memory, and a BTree lookup whose key falls
    /// outside every page range performs no comparisons. Two paths are also
    /// structurally invisible: `count_rows` builds no scanner, and a scan whose
    /// stream is dropped before it drains never reports.
    /// Counts **scalar** index consultation only — `ScanRequest`-based Lance
    /// scans. Vector and full-text searches go through Lance's `nearest()` /
    /// `full_text_search()`, build no `ScanRequest`, and are counted separately
    /// by [`Self::vector_index_scans`] and [`Self::fts_index_scans`]. A vector
    /// query therefore leaves this field at zero however it executed.
    pub index_scans: u64,
    /// Sum of Lance's `index_comparisons` across the scans in this query.
    ///
    /// A work proxy whose unit depends on the index type (rows per searched
    /// BTree leaf, bitmaps intersected, ids scored), so its presence is
    /// meaningful and its magnitude is not.
    pub index_comparisons: u64,
    /// Sum of Lance's `iops` across the scans in this query.
    ///
    /// Storage I/O operations, which fall with the number of fragments a table
    /// holds — measured at roughly five per fragment on a full scan. That makes
    /// it the one per-query counter known to move across a **compaction**, which
    /// is what it exists for: `CompactionStats` reports a compaction at run
    /// level, and a differential oracle comparing two queries needs a per-query
    /// signal instead.
    ///
    /// It counts *physical* reads, so unlike the row counters it is sensitive to
    /// caching. Every scan currently opens a fresh dataset, so it is stable; a
    /// dataset cache would shrink it on a warm read the way one already would
    /// for `index_scans`. Do not read it as "did this query touch storage".
    pub lance_iops: u64,
    /// Number of Lance scans for which the execution-stats callback fired.
    ///
    /// The denominator for [`Self::index_scans`]. A zero there is ambiguous on
    /// its own — no scan ran, no index was consulted, or the callback was never
    /// wired — and this field is what separates those. Check it is nonzero
    /// whenever you rely on `index_scans` being zero.
    pub scans_reported: u64,
    /// Sub-plan executions performed per outer row.
    ///
    /// Every per-row subquery execution counts: an `EXISTS {}`, `COUNT {}` or
    /// `COLLECT {}` evaluated per row, a correlated `CALL {}` per row it does
    /// not serve from its cache, and the pattern-comprehension fallback. A
    /// subquery planned as a join reads zero here.
    ///
    /// An unanchored pattern comprehension plans once and then executes per
    /// outer row. When its value does not depend on the outer row, every
    /// execution after the first recomputes the same answer, so this growing
    /// with the row count is the defect rather than a symptom of it (#206).
    pub subquery_executions: u64,
    /// Vector searches that consulted a vector index.
    ///
    /// Nonzero proves an ANN index was searched. Zero, with
    /// [`Self::searches_reported`] nonzero, proves the search ran brute force —
    /// which happens whenever no vector index exists, and also when one exists
    /// but was never built against the data.
    ///
    /// Derived from Lance's `partitions_searched`, which counts IVF partitions
    /// probed. It answers *was* an index searched, never how hard: Lance wraps
    /// HNSW as an IVF sub-index, and a `Flat` index is a single partition, so a
    /// consulted `Flat` index reads 1.
    pub vector_index_scans: u64,
    /// Full-text searches that consulted an inverted index.
    ///
    /// The FTS counterpart of [`Self::vector_index_scans`], with the same
    /// meaning and the same denominator.
    pub fts_index_scans: u64,
    /// Vector and full-text searches for which the stats callback fired.
    ///
    /// The denominator for the two fields above, and the reason a zero in
    /// either is falsifiable rather than merely absent. Separate from
    /// [`Self::scans_reported`] because they count different things: that one
    /// counts `ScanRequest` scans, this one counts searches.
    pub searches_reported: u64,
    /// Physical plans built while answering this query.
    ///
    /// One for the query's own plan, plus one for every sub-plan built at
    /// execution time: a correlated subquery's body is planned once per outer
    /// row, and a Locy clause body once per fixpoint iteration. A count that
    /// grows with the data is a re-plan per row or per iteration.
    pub physical_plans: u64,
    /// Wall time spent building those physical plans.
    ///
    /// Distinct from [`Self::plan_time`], which is the logical planning the API
    /// layer does before execution. This one is measured inside execution, so
    /// it is also contained in [`Self::exec_time`].
    pub physical_plan_time: Duration,
    /// Breadth-first searches started by `shortestPath` / `allShortestPaths`.
    ///
    /// One per distinct source an operator searched from: rows that share a
    /// source share one search, however many targets it answers. A count that
    /// grows with the number of targets is a search per row (A8).
    pub shortest_path_searches: u64,
    /// Per-vertex adjacency lookups made by `shortestPath` /
    /// `allShortestPaths`: one per vertex expanded, per edge type and per
    /// direction.
    ///
    /// Bounded by the vertices the searches expand, not by the paths emitted:
    /// the search records each hop's edge, so building the output reads no
    /// adjacency. Reported by the shortest-path operator only.
    pub shortest_path_adjacency_reads: u64,
    /// Optimizer rewrites the planner tried and declined for this query.
    ///
    /// Each decline left a slower plan in place: a subquery evaluated per
    /// outer row instead of joined, a filter over a cross join instead of a
    /// hash join. Zero means no rewrite that was tried fell back.
    pub rewrites_declined: u64,
    /// [`Self::rewrites_declined`] by reason code (`rewrite.reason`, for
    /// example `decorrelate.correlated_predicate`), the same codes
    /// `EXPLAIN` lists among its warnings.
    pub rewrites_declined_by_reason: std::collections::BTreeMap<String, u64>,
}

/// Single result row from a query.
#[derive(Debug, Clone)]
pub struct Row {
    /// Column names shared across all rows in a result set.
    pub(crate) columns: Arc<Vec<String>>,
    /// Column values for this row.
    pub(crate) values: Vec<Value>,
}

impl Row {
    /// Create a new row from columns and values.
    pub fn new(columns: Arc<Vec<String>>, values: Vec<Value>) -> Self {
        Self { columns, values }
    }

    /// Returns the column names for this row.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Returns the column values for this row.
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Consumes the row, returning the column values.
    pub fn into_values(self) -> Vec<Value> {
        self.values
    }

    /// Gets a typed value by column name.
    ///
    /// # Errors
    ///
    /// Returns `UniError::Query` if the column is missing,
    /// or `UniError::Type` if it cannot be converted.
    pub fn get<T: FromValue>(&self, column: &str) -> Result<T> {
        let idx = self
            .columns
            .iter()
            .position(|c| c == column)
            .ok_or_else(|| UniError::Query {
                message: format!("Column '{}' not found", column),
                query: None,
            })?;
        self.get_idx(idx)
    }

    /// Gets a typed value by column index.
    ///
    /// # Errors
    ///
    /// Returns `UniError::Query` if the index is out of bounds,
    /// or `UniError::Type` if it cannot be converted.
    pub fn get_idx<T: FromValue>(&self, index: usize) -> Result<T> {
        if index >= self.values.len() {
            return Err(UniError::Query {
                message: format!("Column index {} out of bounds", index),
                query: None,
            });
        }
        T::from_value(&self.values[index])
    }

    /// Tries to get a typed value, returning `None` on failure.
    pub fn try_get<T: FromValue>(&self, column: &str) -> Option<T> {
        self.get(column).ok()
    }

    /// Gets the raw `Value` by column name.
    pub fn value(&self, column: &str) -> Option<&Value> {
        let idx = self.columns.iter().position(|c| c == column)?;
        self.values.get(idx)
    }

    /// Returns all column-value pairs as a map.
    pub fn as_map(&self) -> HashMap<&str, &Value> {
        self.columns
            .iter()
            .zip(&self.values)
            .map(|(col, val)| (col.as_str(), val))
            .collect()
    }

    /// Converts this row to a JSON object.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self.as_map()).unwrap_or(serde_json::Value::Null)
    }
}

impl std::ops::Index<usize> for Row {
    type Output = Value;
    fn index(&self, index: usize) -> &Self::Output {
        &self.values[index]
    }
}

/// Warnings emitted during query execution.
///
/// Warnings indicate potential issues but do not prevent the query from
/// completing.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum QueryWarning {
    /// An index is unavailable (e.g., still being rebuilt).
    IndexUnavailable {
        /// The label that the index is for.
        label: String,
        /// The name of the unavailable index.
        index_name: String,
        /// Reason the index is unavailable.
        reason: String,
    },
    /// A property filter could not use an index.
    NoIndexForFilter {
        /// The label being filtered.
        label: String,
        /// The property being filtered.
        property: String,
    },
    /// RRF fusion was requested in point-computation context where no global
    /// ranking is available, so it degenerated to equal-weight fusion.
    ///
    /// No longer emitted: `similar_to`'s default fusion is `method: 'mean'`,
    /// and an explicit `method: 'rrf'` over several sources is refused.
    #[deprecated(
        since = "7.0.0",
        note = "never emitted: similar_to defaults to method 'mean' and refuses 'rrf' over several sources; removed in 8.0.0"
    )]
    RrfPointContext,
    /// A read names a label or relationship type the catalog lacks, and the
    /// catalog has one that differs only in case.
    ///
    /// Case matters: the read finds what is stored under the name as written,
    /// often nothing.
    NameInOtherCase {
        /// What the name stands for.
        kind: NameKind,
        /// The name as the statement writes it.
        name: String,
        /// The name the catalog has.
        similar: String,
    },
    /// Generic warning message.
    Other(String),
}

impl std::fmt::Display for QueryWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryWarning::IndexUnavailable {
                label,
                index_name,
                reason,
            } => {
                write!(
                    f,
                    "Index '{}' on label '{}' is unavailable: {}",
                    index_name, label, reason
                )
            }
            QueryWarning::NoIndexForFilter { label, property } => {
                write!(
                    f,
                    "No index available for filter on {}.{}, using full scan",
                    label, property
                )
            }
            #[expect(deprecated, reason = "kept for one release so matches keep compiling")]
            QueryWarning::RrfPointContext => {
                write!(
                    f,
                    "RRF fusion degenerated to equal-weight fusion in point-computation context \
                     (no global ranking available). Consider using method: 'weighted' with explicit weights."
                )
            }
            QueryWarning::NameInOtherCase {
                kind,
                name,
                similar,
            } => {
                write!(f, "There is no {kind} `{name}`; did you mean `{similar}`?")
            }
            QueryWarning::Other(msg) => write!(f, "{}", msg),
        }
    }
}

/// Collection of query result rows.
#[derive(Debug)]
pub struct QueryResult {
    /// Column names shared across all rows.
    pub(crate) columns: Arc<Vec<String>>,
    /// Result rows.
    pub(crate) rows: Vec<Row>,
    /// Warnings emitted during query execution.
    pub(crate) warnings: Vec<QueryWarning>,
    /// Execution timing metrics.
    pub(crate) metrics: QueryMetrics,
}

impl QueryResult {
    /// Create a new query result.
    #[doc(hidden)]
    pub fn new(
        columns: Arc<Vec<String>>,
        rows: Vec<Row>,
        warnings: Vec<QueryWarning>,
        metrics: QueryMetrics,
    ) -> Self {
        Self {
            columns,
            rows,
            warnings,
            metrics,
        }
    }

    /// Returns the column names.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Returns the number of rows.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Returns `true` if there are no rows.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Returns all rows.
    pub fn rows(&self) -> &[Row] {
        &self.rows
    }

    /// Consumes the result, returning the rows.
    pub fn into_rows(self) -> Vec<Row> {
        self.rows
    }

    /// Returns an iterator over the rows.
    pub fn iter(&self) -> impl Iterator<Item = &Row> {
        self.rows.iter()
    }

    /// Returns warnings emitted during execution.
    pub fn warnings(&self) -> &[QueryWarning] {
        &self.warnings
    }

    /// Returns `true` if the query produced any warnings.
    pub fn has_warnings(&self) -> bool {
        !self.warnings.is_empty()
    }

    /// Returns execution timing metrics.
    pub fn metrics(&self) -> &QueryMetrics {
        &self.metrics
    }

    /// Update the parse timing and total time on the metrics.
    ///
    /// Used when the parse phase happens outside `execute_ast_internal` (e.g.,
    /// in `execute_internal_with_config` which parses first, then delegates).
    #[doc(hidden)]
    pub fn update_parse_timing(
        &mut self,
        parse_time: std::time::Duration,
        total_time: std::time::Duration,
    ) {
        self.metrics.parse_time = parse_time;
        self.metrics.total_time = total_time;
    }

    /// Fill in parse and plan timing measured upstream of result assembly.
    ///
    /// The cached read path parses and plans in the session layer and only then
    /// calls into execution, so the assembling function has no way to observe
    /// either duration. Without this the two fields report zero on every cached
    /// read — measurements taken and thrown away.
    #[doc(hidden)]
    pub fn set_frontend_timing(
        &mut self,
        parse_time: std::time::Duration,
        plan_time: std::time::Duration,
    ) {
        self.metrics.parse_time = parse_time;
        self.metrics.plan_time = plan_time;
    }

    /// Attach execution counters harvested from the executor.
    ///
    /// Takes the shape `Executor::take_counters` returns.
    #[doc(hidden)]
    pub fn set_counters(&mut self, counters: uni_store::CounterSnapshot) {
        self.metrics.apply_counters(&counters);
    }

    /// Attach the per-reason breakdown of declined rewrites.
    ///
    /// Takes the shape `Executor::take_declined_reasons` returns.
    #[doc(hidden)]
    pub fn set_declined_reasons(&mut self, reasons: std::collections::BTreeMap<String, u64>) {
        self.metrics.rewrites_declined_by_reason = reasons;
    }
}

impl IntoIterator for QueryResult {
    type Item = Row;
    type IntoIter = std::vec::IntoIter<Row>;

    fn into_iter(self) -> Self::IntoIter {
        self.rows.into_iter()
    }
}

impl QueryMetrics {
    /// Stamp a `CounterSnapshot` onto these metrics.
    ///
    /// One mapping, used by every result type that reports counters. It used to
    /// live inside `QueryResult::set_counters`, which meant a result type that
    /// was not a `QueryResult` — a Locy rule evaluation, say — had no way to
    /// report them short of copying the list. None was copied, so
    /// `LocyResult::metrics().rows_scanned` read 0 however much the rules
    /// scanned, which is the trap the field docs on [`Self::cache_hits`]
    /// describe: an assertion against it compiled and silently never fired.
    pub fn apply_counters(&mut self, c: &uni_store::CounterSnapshot) {
        self.l0_reads = c.l0_rows as usize;
        self.storage_reads = c.storage_rows as usize;
        self.rows_scanned = c.rows_scanned as usize;
        self.branch_scans = c.branch_scans;
        self.snapshot_reads = c.snapshot_reads;
        self.index_scans = c.index_scans;
        self.index_comparisons = c.index_comparisons;
        self.lance_iops = c.lance_iops;
        self.scans_reported = c.scans_reported;
        self.subquery_executions = c.subquery_executions;
        self.vector_index_scans = c.vector_index_scans;
        self.fts_index_scans = c.fts_index_scans;
        self.searches_reported = c.searches_reported;
        self.physical_plans = c.physical_plans;
        self.physical_plan_time = Duration::from_nanos(c.planning_nanos);
        self.rewrites_declined = c.rewrites_declined;
        self.shortest_path_searches = c.shortest_path_searches;
        self.shortest_path_adjacency_reads = c.shortest_path_adjacency_reads;
    }
}

/// Result of a write operation (CREATE, SET, DELETE, etc.).
///
/// The counters are the statement's side effects in the openCypher TCK's
/// vocabulary (`+nodes`, `-nodes`, `+relationships`, `-relationships`,
/// `+properties`, `-properties`, `+labels`, `-labels`). A property is the
/// triple (entity, key, value): adding one counts in
/// [`properties_set`](Self::properties_set), removing one in
/// [`properties_removed`](Self::properties_removed), overwriting one with a
/// different value in both, and assigning the value it already has in
/// neither. An entity created and changed by the same statement reports
/// only its final state. The properties of a deleted node or relationship
/// are not counted as removed. Labels count
/// per node they are added to or removed from, and only when the node's
/// label set changes (`labelsAdded` / `labelsRemoved`). The TCK's
/// side effects are a graph diff taken by its harness, not these counters.
#[derive(Debug)]
pub struct ExecuteResult {
    /// Number of entities affected.
    pub(crate) affected_rows: usize,
    /// Number of nodes created.
    pub(crate) nodes_created: usize,
    /// Number of nodes deleted.
    pub(crate) nodes_deleted: usize,
    /// Number of relationships created.
    pub(crate) relationships_created: usize,
    /// Number of relationships deleted.
    pub(crate) relationships_deleted: usize,
    /// Number of properties set.
    pub(crate) properties_set: usize,
    /// Number of properties removed.
    pub(crate) properties_removed: usize,
    /// Number of labels added.
    pub(crate) labels_added: usize,
    /// Number of labels removed.
    pub(crate) labels_removed: usize,
    /// Execution timing metrics.
    pub(crate) metrics: QueryMetrics,
}

impl ExecuteResult {
    /// Create a new execute result with only an affected row count.
    ///
    /// All per-type counters default to zero. Use [`with_details`](Self::with_details)
    /// to populate detailed mutation statistics.
    #[doc(hidden)]
    pub fn new(affected_rows: usize) -> Self {
        Self {
            affected_rows,
            nodes_created: 0,
            nodes_deleted: 0,
            relationships_created: 0,
            relationships_deleted: 0,
            properties_set: 0,
            properties_removed: 0,
            labels_added: 0,
            labels_removed: 0,
            metrics: QueryMetrics::default(),
        }
    }

    /// Create an execute result with detailed per-type mutation counters and metrics.
    #[doc(hidden)]
    pub fn with_details(
        affected_rows: usize,
        stats: &uni_store::runtime::l0::MutationStats,
        metrics: QueryMetrics,
    ) -> Self {
        Self {
            affected_rows,
            nodes_created: stats.nodes_created,
            nodes_deleted: stats.nodes_deleted,
            relationships_created: stats.relationships_created,
            relationships_deleted: stats.relationships_deleted,
            properties_set: stats.properties_set,
            properties_removed: stats.properties_removed,
            labels_added: stats.labels_added,
            labels_removed: stats.labels_removed,
            metrics,
        }
    }

    /// Returns the number of affected entities.
    pub fn affected_rows(&self) -> usize {
        self.affected_rows
    }

    /// Returns the number of nodes created.
    pub fn nodes_created(&self) -> usize {
        self.nodes_created
    }

    /// Returns the number of nodes deleted.
    pub fn nodes_deleted(&self) -> usize {
        self.nodes_deleted
    }

    /// Returns the number of relationships created.
    pub fn relationships_created(&self) -> usize {
        self.relationships_created
    }

    /// Returns the number of relationships deleted.
    pub fn relationships_deleted(&self) -> usize {
        self.relationships_deleted
    }

    /// Returns the number of properties set (`+properties`): added, or
    /// overwritten with a different value.
    pub fn properties_set(&self) -> usize {
        self.properties_set
    }

    /// Returns the number of properties removed (`-properties`): removed,
    /// set to null, or overwritten with a different value. A deleted
    /// entity's properties are not counted.
    pub fn properties_removed(&self) -> usize {
        self.properties_removed
    }

    /// Returns the number of labels added, counted per node.
    pub fn labels_added(&self) -> usize {
        self.labels_added
    }

    /// Returns the number of labels removed, counted per node.
    pub fn labels_removed(&self) -> usize {
        self.labels_removed
    }

    /// Returns execution timing metrics.
    pub fn metrics(&self) -> &QueryMetrics {
        &self.metrics
    }
}

/// Cursor-based result streaming for large result sets.
pub struct QueryCursor {
    /// Column names shared across all rows.
    pub(crate) columns: Arc<Vec<String>>,
    /// Async stream of row batches.
    pub(crate) stream: Pin<Box<dyn Stream<Item = Result<Vec<Row>>> + Send>>,
}

impl QueryCursor {
    /// Create a new query cursor.
    #[doc(hidden)]
    pub fn new(
        columns: Arc<Vec<String>>,
        stream: Pin<Box<dyn Stream<Item = Result<Vec<Row>>> + Send>>,
    ) -> Self {
        Self { columns, stream }
    }

    /// Returns the column names.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Fetches the next batch of rows.
    pub async fn next_batch(&mut self) -> Option<Result<Vec<Row>>> {
        use futures::StreamExt;
        self.stream.next().await
    }

    /// Consumes all remaining rows into a single vector.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered while streaming.
    pub async fn collect_remaining(mut self) -> Result<Vec<Row>> {
        use futures::StreamExt;
        let mut rows = Vec::new();
        while let Some(batch_res) = self.stream.next().await {
            rows.extend(batch_res?);
        }
        Ok(rows)
    }
}
