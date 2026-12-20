// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Repros for #363, #364 and the K5 metrics audit (M1/M2): PROFILE numbers
//! must be true or explicitly unmeasured.
//!
//! - #363: transparent wrappers reported 0 rows for the rows they passed.
//! - #364: a full `SortExec` reported ~0.001 ms for a sort of tens of ms.
//! - M1: operators without metrics read as 0 rows; M2: a parent's timer held
//!   across its child's polls made operator times sum past the wall time.

// Rust guideline compliant

use std::time::Instant;

use anyhow::{Result, anyhow};
use uni_db::{DataType, Uni, UniConfig};

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// `n` items with `seq` = a permutation of `0..n` and `name` = `name-{seq}`.
async fn items(n: i64) -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    db.schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .property("name", DataType::String)
        .done()
        .label("Tag")
        .property("t", DataType::Int64)
        .done()
        .edge_type("MEMBER", &["Item"], &["Tag"])
        .property("pos", DataType::Int64)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    // A fixed permutation (multiplier coprime with any power of two).
    tx.execute(&format!(
        "UNWIND range(0, {last}) AS x \
         WITH (x * 2654435761) % {n} AS s \
         CREATE (:Item {{seq: s, name: 'name-' + toString(s)}})",
        last = n - 1
    ))
    .await?;
    tx.commit().await?;
    Ok(db)
}

/// `items(n)` plus one `Tag` and membership edges for 3 of every 4 items.
async fn items_with_members(n: i64) -> Result<Uni> {
    let db = items(n).await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Tag {t: 1})").await?;
    tx.execute(
        "MATCH (i:Item), (t:Tag) WHERE i.seq % 4 = 1 OR i.seq % 4 = 3 \
         CREATE (i)-[:MEMBER {pos: -1}]->(t)",
    )
    .await?;
    tx.execute(
        "MATCH (i:Item), (t:Tag) WHERE i.seq % 4 >= 2 \
         CREATE (i)-[:MEMBER {pos: 5}]->(t)",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

fn ints(rows: &[uni_db::Row], col: &str) -> Result<Vec<i64>> {
    rows.iter()
        .map(|r| r.get::<i64>(col).map_err(|e| anyhow!("{col}: {e}")))
        .collect()
}

/// The fastest of `runs` direct Arrow sorts of `keys`, in ms. The minimum is
/// the figure least inflated by a loaded machine.
fn direct_sort_ms(keys: &arrow::array::Int64Array, runs: usize) -> Result<f64> {
    let mut best = f64::INFINITY;
    for _ in 0..runs {
        let t = Instant::now();
        let idx = arrow::compute::sort_to_indices(keys, None, None)?;
        let _ = arrow::compute::take(keys, &idx, None)?;
        best = best.min(t.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(best)
}

// ---------------------------------------------------------------- #363

/// #363: transparent wrappers must report the rows that pass through them.
#[tokio::test(flavor = "multi_thread")]
async fn issue_363_wrapper_operators_report_rows() -> Result<()> {
    let db = items(32).await?;
    let s = db.session();
    for (tag, q, want) in [
        (
            "nonempty",
            "MATCH (i:Item) WHERE i.seq >= 8 RETURN i.seq AS k ORDER BY k",
            24usize,
        ),
        (
            "empty",
            "MATCH (i:Item) WHERE i.seq >= 800 RETURN i.seq AS k ORDER BY k",
            0,
        ),
    ] {
        let tx = s.tx().await?;
        let (r, p) = tx.query_with(q).profile().await?;
        tx.rollback();
        assert_eq!(r.rows().len(), want);
        let rows_of = |name: &str| -> Vec<Option<usize>> {
            p.runtime_stats
                .iter()
                .filter(|o| o.operator == name)
                .map(|o| o.actual_rows)
                .collect()
        };
        let (filter, read_set, guards, sort) = (
            rows_of("FilterExec"),
            rows_of("ReadSetRecordingExec"),
            rows_of("DeadlineGuardExec"),
            rows_of("SortExec"),
        );
        eprintln!(
            "#363 {tag}: results={} filter={filter:?} read_set={read_set:?} guards={guards:?} sort={sort:?}",
            r.rows().len()
        );
        assert!(!read_set.is_empty(), "read-set wrapper present under SSI");
        assert!(
            read_set.iter().chain(&guards).all(|&n| n == Some(want)),
            "#363 {tag}: wrappers report {read_set:?}/{guards:?}, {want} rows passed through"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------- #364

/// #364, engine level: a full `SortExec`'s reported time must cover its sort,
/// or be reported as unmeasured. A figure far below the work done is the
/// defect; `None` is the honest answer while DataFusion's metric is wrong.
/// The bounded (`TopK`) sort is timed correctly and must stay measured.
#[tokio::test(flavor = "multi_thread")]
async fn issue_364_full_sort_time_covers_the_sort() -> Result<()> {
    const N: i64 = 8192;
    let db = items(N).await?;
    db.flush().await?;
    let s = db.session();
    let mut full = Vec::new();
    let mut topk = Vec::new();
    for round in 0..7 {
        let (r, p) = s
            .query_with("MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k")
            .profile()
            .await?;
        assert_eq!(ints(r.rows(), "k")?, (0..N).collect::<Vec<_>>());
        let (r2, p2) = s
            .query_with("MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k LIMIT 8191")
            .profile()
            .await?;
        assert_eq!(r2.rows().len(), 8191);
        let sort = |p: &uni_db::ProfileOutput| {
            p.runtime_stats
                .iter()
                .find(|o| o.operator.starts_with("SortExec"))
                .map(|o| (o.time_ms, o.actual_rows))
        };
        let (full_ms, full_rows) = sort(&p).expect("full sort");
        let (topk_ms, topk_rows) = sort(&p2).expect("topk sort");
        assert_eq!(full_rows, Some(N as usize), "full sort rows");
        assert_eq!(topk_rows, Some(8191), "topk sort rows");
        if round > 0 {
            full.push(full_ms);
            topk.push(topk_ms.expect("a TopK sort times its work and must report it"));
        }
    }
    topk.sort_by(f64::total_cmp);
    let topk_med = topk[topk.len() / 2];

    let keys =
        arrow::array::Int64Array::from((0..N).map(|x| (x * 2654435761) % N).collect::<Vec<_>>());
    let direct = direct_sort_ms(&keys, 7)?;
    eprintln!("#364 full sort time_ms={full:?} TopK median={topk_med:.6} direct sort={direct:.6}");
    if full.iter().any(Option::is_some) {
        let mut measured: Vec<f64> = full
            .iter()
            .map(|t| t.ok_or_else(|| anyhow!("a full sort reported both measured and not")))
            .collect::<Result<_>>()?;
        measured.sort_by(f64::total_cmp);
        let full_med = measured[measured.len() / 2];
        assert!(
            full_med >= direct * 0.25,
            "#364: full SortExec reports {full_med:.6} ms; sorting the same keys directly \
             takes {direct:.6} ms. Report it as unmeasured (None) rather than a false figure."
        );
    }
    Ok(())
}

/// #364, dependency level: DataFusion's own `SortExec`, no UniDB code.
///
/// **This test pins the upstream defect, and fails once it is fixed.**
/// DataFusion 54.x/55.x drop `in_mem_sort_stream`'s timer before the deferred
/// sort of the single-batch and concatenate paths runs, so `elapsed_compute`
/// misses the sort there; the streaming-merge path is timed. Only the
/// single-batch shape is asserted as missed: on the concatenate path the timer
/// still covers `concat_batches`, which in a debug build costs about as much
/// as the sort it misses (measured 4.87 ms against a 5.04 ms direct sort), so
/// no time ratio separates it; it is printed, not asserted. 56.0.0 measures
/// the sort where it runs (apache/datafusion#26242). PROFILE relies on this
/// being true: `datafusion_time_is_wrong` in `uni-query`'s `executor/core.rs`
/// reports a full sort's time as `None`. When this test fails after a
/// DataFusion upgrade, delete that exception and this test's inversion: the
/// assertion becomes "every shape covers its sort".
#[tokio::test(flavor = "multi_thread")]
async fn issue_364_datafusion_sortexec_elapsed_compute() -> Result<()> {
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, expressions::col};
    use datafusion::physical_plan::{ExecutionPlan, collect, sorts::sort::SortExec};
    use datafusion::prelude::{SessionConfig, SessionContext};

    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        arrow::datatypes::DataType::Int64,
        false,
    )]));
    let mut covered = Vec::new();
    let mut missed = Vec::new();
    // The concatenate shape's figure is printed only; see the doc comment.
    const PRINTED_ONLY: &str = "concat<1MiB";
    // (shape, rows, batch_size)
    for (shape, n, batch_size) in [
        ("single-batch", 1_000_000i64, 2_000_000usize),
        ("concat<1MiB", 100_000, 8192),
        ("merge>1MiB", 1_000_000, 8192),
    ] {
        let keys = Int64Array::from((0..n).map(|x| (x * 2654435761) % n).collect::<Vec<_>>());
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(keys.clone())])?;
        let direct_ms = direct_sort_ms(&keys, 3)?;

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(batch_size));
        let chunks: Vec<RecordBatch> = (0..n as usize)
            .step_by(batch_size)
            .map(|o| batch.slice(o, batch_size.min(n as usize - o)))
            .collect();
        let nbatches = chunks.len();
        let input = MemorySourceConfig::try_new_exec(&[chunks], schema.clone(), None)?;
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(col("k", &schema)?)])
            .ok_or_else(|| anyhow!("empty ordering"))?;
        let sort: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, input));
        let t = Instant::now();
        let out = collect(sort.clone(), ctx.task_ctx()).await?;
        let wall_ms = t.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), n as usize);
        let m = sort
            .metrics()
            .ok_or_else(|| anyhow!("SortExec has metrics"))?;
        let compute_ms =
            m.elapsed_compute()
                .ok_or_else(|| anyhow!("SortExec registers elapsed_compute"))? as f64
                / 1e6;
        eprintln!(
            "#364 DF {} {shape}: {n} rows in {nbatches} batches | elapsed_compute={compute_ms:.6} ms \
             wall={wall_ms:.3} ms direct sort={direct_ms:.3} ms",
            datafusion::DATAFUSION_VERSION
        );
        if shape == PRINTED_ONLY {
            continue;
        }
        if compute_ms < direct_ms * 0.25 {
            missed.push(shape);
        } else {
            covered.push(shape);
        }
    }
    assert_eq!(
        (missed.as_slice(), covered.as_slice()),
        (&["single-batch"][..], &["merge>1MiB"][..]),
        "#364: DataFusion {}'s SortExec timing changed. If the deferred paths are now \
         covered, upstream fixed #364: remove the full-sort case of `datafusion_time_is_wrong` from \
         uni-query executor/core.rs and make this test assert every shape is covered.",
        datafusion::DATAFUSION_VERSION
    );
    Ok(())
}

/// DataFusion's own joins, no UniDB code: `HashJoinExec` and `CrossJoinExec`
/// hold their `build_time` timer (part of `elapsed_compute`) across the poll
/// that drains the build-side child, so the join's time contains the child's.
///
/// **This test pins the upstream behaviour, and fails once it changes.**
/// PROFILE relies on it: `datafusion_time_is_wrong` (uni-query
/// `executor/core.rs`) reports these joins' time as `None`. DataFusion 56.0.0
/// times only `CrossJoinExec`'s concatenation; when an upgrade makes a join
/// here stop containing its child, drop that join from the exception.
///
/// The build child is a `TopK` sort over 1M rows, which times its own work
/// correctly (the bounded sort is not #364's path), so the child's
/// `elapsed_compute` is the work the join must not contain.
#[tokio::test(flavor = "multi_thread")]
async fn datafusion_join_build_time_includes_the_build_child() -> Result<()> {
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, expressions::col};
    use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, PartitionMode};
    use datafusion::physical_plan::{ExecutionPlan, collect, sorts::sort::SortExec};
    use datafusion::prelude::SessionContext;

    const N: i64 = 1_000_000;
    let schema = |name: &str| {
        Arc::new(Schema::new(vec![Field::new(
            name,
            arrow::datatypes::DataType::Int64,
            false,
        )]))
    };
    let (ls, rs) = (schema("l"), schema("r"));
    let keys = Int64Array::from((0..N).map(|x| (x * 2654435761) % N).collect::<Vec<_>>());
    let left_batch = RecordBatch::try_new(ls.clone(), vec![Arc::new(keys)])?;
    let right_batch = RecordBatch::try_new(
        rs.clone(),
        vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
    )?;
    let ctx = SessionContext::new();

    let mut report = Vec::new();
    for kind in ["HashJoinExec", "CrossJoinExec"] {
        let input =
            MemorySourceConfig::try_new_exec(&[vec![left_batch.clone()]], ls.clone(), None)?;
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(col("l", &ls)?)])
            .ok_or_else(|| anyhow!("empty ordering"))?;
        // A TopK of 64 rows: the whole 1M-row input is read and ranked.
        let build: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ordering, input).with_fetch(Some(64)));
        let probe =
            MemorySourceConfig::try_new_exec(&[vec![right_batch.clone()]], rs.clone(), None)?;
        let join: Arc<dyn ExecutionPlan> = if kind == "HashJoinExec" {
            Arc::new(HashJoinExec::try_new(
                build.clone(),
                probe,
                vec![(col("l", &ls)?, col("r", &rs)?)],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?)
        } else {
            Arc::new(CrossJoinExec::new(build.clone(), probe))
        };
        let out = collect(join.clone(), ctx.task_ctx()).await?;
        let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        let ms = |p: &Arc<dyn ExecutionPlan>| -> Result<f64> {
            let m = p.metrics().ok_or_else(|| anyhow!("metrics"))?;
            Ok(m.elapsed_compute()
                .ok_or_else(|| anyhow!("elapsed_compute"))? as f64
                / 1e6)
        };
        let (join_ms, build_ms) = (ms(&join)?, ms(&build)?);
        eprintln!(
            "DF {} {kind}: rows={rows} join elapsed_compute={join_ms:.3} ms, build child \
             (TopK) elapsed_compute={build_ms:.3} ms",
            datafusion::DATAFUSION_VERSION
        );
        report.push((kind, join_ms >= build_ms * 0.9, join_ms, build_ms));
    }
    assert!(
        report.iter().all(|r| r.1),
        "DataFusion {}'s join timing changed: a join no longer contains its build \
         child's time {report:?}. Drop that join from `datafusion_time_is_wrong` \
         in uni-query executor/core.rs, and from this test.",
        datafusion::DATAFUSION_VERSION
    );
    Ok(())
}

// ------------------------------------------------- M1/M2 (K5 audit)

/// M1: no operator reports 0 (or no) rows for a query that returned rows,
/// on the OPTIONAL MATCH wrappers and the CALL subquery path.
/// M2: operator times summed over the tree stay within the query's wall
/// time — a sum above it on these pipelines is double counting.
#[tokio::test(flavor = "multi_thread")]
async fn audit_m1_m2_profile_counters() -> Result<()> {
    let db = items_with_members(2048).await?;
    db.flush().await?;
    let s = db.session();
    let dump = |p: &uni_db::ProfileOutput| {
        p.runtime_stats
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    };
    let mut problems = Vec::new();
    for (tag, q) in [
        (
            "optional-match",
            "MATCH (i:Item) OPTIONAL MATCH (i)-[r:MEMBER]->(t:Tag) RETURN i.seq AS k, t.t AS t",
        ),
        (
            "call-subquery",
            "MATCH (i:Item) CALL { WITH i MATCH (i)-[:MEMBER]->(t:Tag) RETURN count(t) AS c } RETURN sum(c) AS s",
        ),
    ] {
        let (r, p) = s.query_with(q).profile().await?;
        let sum: f64 = p.runtime_stats.iter().filter_map(|o| o.time_ms).sum();
        eprintln!(
            "M {tag}: rows={} total_ms={} sum_operator_ms={sum:.3}\n   {:?}",
            r.rows().len(),
            p.total_time_ms,
            dump(&p)
        );
        for o in &p.runtime_stats {
            if o.actual_rows.unwrap_or(0) == 0
                && !r.rows().is_empty()
                && o.operator != "DeadlineGuardExec"
            {
                problems.push(format!(
                    "{tag}: {} reports {:?} rows",
                    o.operator, o.actual_rows
                ));
            }
        }
        if sum > p.total_time_ms as f64 + 1.0 {
            problems.push(format!(
                "{tag}: operator times sum to {sum:.3} ms > wall {} ms",
                p.total_time_ms
            ));
        }
    }
    assert!(problems.is_empty(), "M1/M2: {problems:#?}");
    Ok(())
}
