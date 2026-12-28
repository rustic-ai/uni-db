// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Repros for #360 (correlated subqueries planned per outer row) and #361
//! (no TopK under SKIP), and the F1 audit probes of their class (K4 of the
//! 2026-12-19 remediation RFC).
//!
//! Each test asserts the correct behaviour and prints the measured values
//! beside what they should be.

use std::collections::BTreeSet;

use anyhow::{Result, anyhow};
use uni_db::{DataType, IndexType, ScalarType, Uni, UniConfig, Value};
fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// `n` items with `seq` = a permutation of `0..n` and `name` = `name-{seq}`.
async fn items(n: i64, hash_index: bool) -> Result<Uni> {
    let db = empty_items(hash_index).await?;
    create_items(&db, 0..n, n, "").await?;
    Ok(db)
}

/// The schema of [`items`], with no data.
async fn empty_items(hash_index: bool) -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    let mut label = db
        .schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .property("name", DataType::String);
    if hash_index {
        label = label.index("name", IndexType::Scalar(ScalarType::Hash));
    }
    label
        .done()
        .label("Tag")
        .property("t", DataType::Int64)
        .done()
        .edge_type("MEMBER", &["Item"], &["Tag"])
        .property("pos", DataType::Int64)
        .done()
        .apply()
        .await?;
    Ok(db)
}

/// Creates the items of `xs` out of `n`, with `more` added to their properties.
async fn create_items(db: &Uni, xs: std::ops::Range<i64>, n: i64, more: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    // A fixed permutation (multiplier coprime with any power of two).
    tx.execute(&format!(
        "UNWIND range({first}, {last}) AS x \
         WITH (x * 2654435761) % {n} AS s \
         CREATE (:Item {{seq: s, name: 'name-' + toString(s){more}}})",
        first = xs.start,
        last = xs.end - 1
    ))
    .await?;
    tx.commit().await?;
    Ok(())
}

fn ints(rows: &[uni_db::Row], col: &str) -> Result<Vec<i64>> {
    rows.iter()
        .map(|r| r.get::<i64>(col).map_err(|e| anyhow!("{col}: {e}")))
        .collect()
}

// ---------------------------------------------------------------- #360

/// Membership of item `k`: 0 none, 1 one inactive edge, 2 one active edge,
/// 3 one inactive and one active edge.
fn membership(k: i64) -> i64 {
    k % 4
}

async fn plans_for_not_exists(n: i64) -> Result<(u64, u64, u64, BTreeSet<i64>)> {
    let db = items(n, false).await?;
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
    let s = db.session();
    let filtered = s
        .query(
            "MATCH (i:Item) \
             WHERE NOT EXISTS { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } \
             RETURN i.seq AS k ORDER BY k",
        )
        .await?;
    let unfiltered = s
        .query(
            "MATCH (i:Item) WHERE NOT EXISTS { MATCH (i)-[r:MEMBER]->(:Tag) } \
             RETURN i.seq AS k ORDER BY k",
        )
        .await?;
    let control = s.query("MATCH (i:Item) RETURN i.seq AS k").await?;
    for q in [
        "MATCH (i:Item) WHERE NOT (i)-[:MEMBER]->(:Tag) RETURN i.seq AS k",
        "MATCH (i:Item) WHERE EXISTS { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } RETURN i.seq AS k",
        "MATCH (i:Item) WHERE NOT EXISTS { MATCH (i)-[r:MEMBER]->(t:Tag) WHERE r.pos >= 0 } RETURN i.seq AS k",
    ] {
        let r = s.query(q).await?;
        eprintln!(
            "#360 N={n} variant plans={} rows={} :: {q}",
            r.metrics().physical_plans,
            r.rows().len()
        );
    }
    let got: BTreeSet<i64> = ints(filtered.rows(), "k")?.into_iter().collect();
    Ok((
        filtered.metrics().physical_plans,
        unfiltered.metrics().physical_plans,
        control.metrics().physical_plans,
        got,
    ))
}

/// #360: a one-hop `NOT EXISTS` with an edge-property filter must not build a
/// physical plan per outer row.
#[tokio::test(flavor = "multi_thread")]
async fn issue_360_one_hop_not_exists_plans_bounded() -> Result<()> {
    let mut filtered_plans = Vec::new();
    for n in [16i64, 128] {
        let (filtered, unfiltered, control, got) = plans_for_not_exists(n).await?;
        let want: BTreeSet<i64> = (0..n).filter(|k| membership(*k) < 2).collect();
        assert_eq!(got, want, "N={n}: wrong NOT EXISTS answer");
        eprintln!(
            "#360 N={n}: plans filtered={filtered} unfiltered={unfiltered} control={control}"
        );
        filtered_plans.push(filtered);
    }
    assert_eq!(
        filtered_plans[0], filtered_plans[1],
        "#360: plan count grows with the outer input (16 -> 128 items): {filtered_plans:?}"
    );
    Ok(())
}

// ---------------------------------------------------------------- #361

fn sort_rows(profile: &uni_db::ProfileOutput) -> Vec<usize> {
    profile
        .runtime_stats
        .iter()
        .filter(|s| s.operator.starts_with("SortExec"))
        .map(|s| {
            s.actual_rows
                .unwrap_or_else(|| panic!("{} reports no row count", s.operator))
        })
        .collect()
}

/// #361: `ORDER BY … SKIP s LIMIT f` must bound its sort at `s + f` rows, as
/// `ORDER BY … LIMIT s + f` does.
#[tokio::test(flavor = "multi_thread")]
async fn issue_361_skip_limit_uses_bounded_sort() -> Result<()> {
    let db = items(4096, false).await?;
    db.flush().await?;
    let s = db.session();
    let (paged, paged_profile) = s
        .query_with("MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k SKIP 64 LIMIT 65")
        .profile()
        .await?;
    let (prefix, prefix_profile) = s
        .query_with("MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k LIMIT 129")
        .profile()
        .await?;
    assert_eq!(ints(paged.rows(), "k")?, (64..129).collect::<Vec<_>>());
    assert_eq!(ints(prefix.rows(), "k")?, (0..129).collect::<Vec<_>>());
    let ops = |p: &uni_db::ProfileOutput| {
        p.runtime_stats
            .iter()
            .map(|o| format!("{}:{:?}", o.operator, o.actual_rows))
            .collect::<Vec<_>>()
    };
    eprintln!("#361 ops skip={:?}", ops(&paged_profile));
    eprintln!("#361 ops prefix={:?}", ops(&prefix_profile));
    let (p, c) = (sort_rows(&paged_profile), sort_rows(&prefix_profile));
    eprintln!(
        "#361 sort rows skip={p:?} prefix={c:?} | peak bytes skip={} prefix={}",
        paged_profile.peak_memory_bytes, prefix_profile.peak_memory_bytes
    );
    assert_eq!(c, vec![129], "control: TopK keeps skip+fetch rows");
    assert_eq!(
        p,
        vec![129],
        "#361: SKIP 64 LIMIT 65 sorted the whole input instead of 129 rows"
    );
    Ok(())
}

/// `n` items like [`items`], each carrying a `pad` string of `width` bytes so
/// that holding many rows costs real memory.
async fn padded_items(n: i64, width: usize) -> Result<Uni> {
    // In parts, so that no statement comes near the statement timeout on a slow
    // machine.
    const PART: i64 = 10_000;
    let db = empty_items(false).await?;
    let pad = format!(", pad: 'name-' + toString(s) + '{}'", "x".repeat(width));
    for first in (0..n).step_by(PART as usize) {
        create_items(&db, first..(first + PART).min(n), n, &pad).await?;
    }
    db.flush().await?;
    Ok(db)
}

/// A large `SKIP` under a low memory limit still answers: `skip + fetch` past
/// the session's batch size keeps the full sort, which spills, rather than a
/// `TopK`, which cannot (fetch pushdown, `SortFetchBound`). A small `SKIP`
/// under the same limit stays a `TopK` (#361).
///
/// Before the bound, the pushed fetch made the first query a `TopK` of 90 010
/// rows of ~250 bytes, which the 24 MiB pool refused with resources
/// exhausted, where the spilling sort it replaced had answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_skip_under_low_memory_keeps_the_spilling_sort() -> Result<()> {
    const N: i64 = 100_000;
    const CAP: usize = 24 * 1024 * 1024;
    let db = padded_items(N, 240).await?;
    let s = db.session();
    let (deep, deep_profile) = s
        .query_with("MATCH (i:Item) RETURN i.seq AS k, i.pad AS pad ORDER BY k SKIP 90000 LIMIT 10")
        .max_memory(CAP)
        .profile()
        .await?;
    assert_eq!(
        ints(deep.rows(), "k")?,
        (90_000..90_010).collect::<Vec<_>>()
    );
    let deep_sorts = sort_rows(&deep_profile);
    eprintln!(
        "large skip ops: {:?}",
        deep_profile
            .runtime_stats
            .iter()
            .map(|o| format!("{}:{:?}", o.operator, o.actual_rows))
            .collect::<Vec<_>>()
    );
    eprintln!(
        "large skip: sort rows {deep_sorts:?}, peak {} bytes under a {CAP} cap",
        deep_profile.peak_memory_bytes
    );
    // A `TopK` emits exactly `skip + fetch` = 90 010 rows. The full sort
    // emits whole `batch_size` batches until the limit above stops pulling,
    // so it reports more (90 112 = 11 x 8192 at the default batch size).
    assert_eq!(deep_sorts.len(), 1, "one sort: {deep_sorts:?}");
    assert!(
        deep_sorts[0] > 90_010,
        "SKIP 90000 LIMIT 10 under a bounded pool must keep the full sort, not a \
         TopK of 90 010 rows: sort rows {deep_sorts:?}"
    );

    let (shallow, shallow_profile) = s
        .query_with("MATCH (i:Item) RETURN i.seq AS k, i.pad AS pad ORDER BY k SKIP 64 LIMIT 65")
        .max_memory(CAP)
        .profile()
        .await?;
    assert_eq!(ints(shallow.rows(), "k")?, (64..129).collect::<Vec<_>>());
    assert_eq!(
        sort_rows(&shallow_profile),
        vec![129],
        "#361: a small SKIP under the same pool stays a TopK of skip + fetch rows"
    );
    Ok(())
}

/// A limit above a per-row `CALL {}` (`GraphApplyExec`) is not pushed into a
/// sort beneath it: the apply drops and repeats rows, so the first `k` sorted
/// inputs need not produce the first `k` outputs. `GraphApplyExec` exposes its
/// input as a physical child, so the fetch pass now walks into that input; it
/// must stop at the apply itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_above_an_apply_is_not_pushed_into_the_sort_below() -> Result<()> {
    let db = items(64, false).await?;
    let tx = db.session().tx().await?;
    // Only the item with seq 2 has members: the sorted first two items (0, 1)
    // produce no rows through the CALL.
    tx.execute(
        "CREATE (:Tag {t: 1}), (:Tag {t: 2}) WITH 1 AS one \
         MATCH (i:Item {seq: 2}), (t:Tag) CREATE (i)-[:MEMBER {pos: t.t}]->(t)",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    let s = db.session();
    let q = "MATCH (i:Item) WITH i ORDER BY i.seq \
             CALL { WITH i MATCH (i)-[:MEMBER]->(t:Tag) RETURN t.t AS t } \
             RETURN i.seq AS k, t LIMIT 2";
    let (r, profile) = s.query_with(q).profile().await?;
    let ops: Vec<String> = profile
        .runtime_stats
        .iter()
        .map(|o| format!("{}:{:?}", o.operator, o.actual_rows))
        .collect();
    eprintln!("limit over apply: ops {ops:?}");
    assert!(
        ops.iter().any(|o| o.starts_with("GraphApplyExec")),
        "the CALL must run per row for this test to mean anything: {ops:?}"
    );
    let mut got: Vec<(i64, i64)> = ints(r.rows(), "k")?
        .into_iter()
        .zip(ints(r.rows(), "t")?)
        .collect();
    got.sort_unstable();
    assert_eq!(got, vec![(2, 1), (2, 2)], "LIMIT 2 over the CALL");
    assert_eq!(
        sort_rows(&profile),
        vec![64],
        "the sort beneath the apply must order every input row"
    );
    Ok(())
}

// ---------------------------------------------------------------- F1

/// `items(n)` plus one `Tag`, with item `k` holding the `membership(k)` edges.
async fn items_with_members(n: i64) -> Result<Uni> {
    let db = items(n, false).await?;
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

/// F1: correlated subquery shapes — `physical_plans` and
/// `subquery_executions` at two outer sizes. A count that grows with the
/// outer input is a per-row plan or execution.
#[tokio::test(flavor = "multi_thread")]
async fn audit_f1_subquery_shapes_plan_per_row() -> Result<()> {
    const SHAPES: &[(&str, &str)] = &[
        (
            "count-subquery-match",
            "MATCH (i:Item) WHERE COUNT { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } = 0 RETURN i.seq AS k",
        ),
        (
            "count-subquery-pattern",
            "MATCH (i:Item) RETURN i.seq AS k, COUNT { (i)-[:MEMBER]->(:Tag) } AS c",
        ),
        (
            "count-join-shape",
            "MATCH (i:Item) WHERE COUNT { MATCH (o:Item) WHERE o.seq = i.seq + 1 } > 0 RETURN i.seq AS k",
        ),
        (
            "exists-join-shape (control)",
            "MATCH (i:Item) WHERE EXISTS { MATCH (o:Item) WHERE o.seq = i.seq + 1 } RETURN i.seq AS k",
        ),
        (
            "collect-subquery",
            "MATCH (i:Item) RETURN i.seq AS k, COLLECT { MATCH (i)-[r:MEMBER]->(t:Tag) RETURN r.pos } AS c",
        ),
        (
            "pattern-comprehension",
            "MATCH (i:Item) RETURN i.seq AS k, [(i)-[r:MEMBER]->(t:Tag) WHERE r.pos >= 0 | r.pos] AS c",
        ),
        (
            "pattern-comprehension-size",
            "MATCH (i:Item) RETURN i.seq AS k, size([(i)-[:MEMBER]->(t:Tag) | t]) AS c",
        ),
        (
            "exists-braces-pattern",
            "MATCH (i:Item) WHERE EXISTS { (i)-[:MEMBER]->(:Tag) } RETURN i.seq AS k",
        ),
        (
            "pattern-predicate (control)",
            "MATCH (i:Item) WHERE (i)-[:MEMBER]->(:Tag) RETURN i.seq AS k",
        ),
        (
            "call-subquery",
            "MATCH (i:Item) CALL { WITH i MATCH (i)-[r:MEMBER]->(t:Tag) RETURN count(t) AS c } RETURN i.seq AS k, c",
        ),
        (
            "optional-match",
            "MATCH (i:Item) OPTIONAL MATCH (i)-[r:MEMBER]->(t:Tag) WHERE r.pos >= 0 RETURN i.seq AS k, t.t AS t",
        ),
    ];
    let small = items_with_members(16).await?;
    let large = items_with_members(128).await?;
    let mut per_row = Vec::new();
    for (tag, q) in SHAPES {
        let a = small.session().query(q).await?;
        let b = large.session().query(q).await?;
        let (pa, pb) = (a.metrics().physical_plans, b.metrics().physical_plans);
        let (ea, eb) = (
            a.metrics().subquery_executions,
            b.metrics().subquery_executions,
        );
        eprintln!(
            "F1 {tag:30} plans N16={pa:4} N128={pb:4} | subquery_executions N16={ea:4} N128={eb:4} | rows {}/{}",
            a.rows().len(),
            b.rows().len()
        );
        if pb > pa || eb > ea {
            per_row.push(*tag);
        }
    }
    assert!(
        per_row.is_empty(),
        "F1: shapes whose plan/execution count grows with the outer input: {per_row:?}"
    );
    Ok(())
}

/// F1: `ORDER BY … LIMIT` shapes — sort output rows (bounded = TopK).
#[tokio::test(flavor = "multi_thread")]
async fn audit_f1_fetch_pushdown_shapes() -> Result<()> {
    let db = items(4096, false).await?;
    db.flush().await?;
    let s = db.session();
    const SHAPES: &[(&str, &str, usize)] = &[
        (
            "order-limit (control)",
            "MATCH (i:Item) RETURN i.seq AS k ORDER BY k LIMIT 10",
            10,
        ),
        (
            "skip-limit",
            "MATCH (i:Item) RETURN i.seq AS k ORDER BY k SKIP 5 LIMIT 5",
            10,
        ),
        (
            "limit-param",
            "MATCH (i:Item) RETURN i.seq AS k ORDER BY k LIMIT $n",
            10,
        ),
        (
            "with-order-limit",
            "MATCH (i:Item) WITH i ORDER BY i.seq LIMIT 10 RETURN i.seq AS k",
            10,
        ),
        (
            "distinct-order-limit",
            "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY k LIMIT 10",
            10,
        ),
        (
            "filter-order-limit",
            "MATCH (i:Item) WHERE i.seq >= 0 RETURN i.seq AS k ORDER BY k LIMIT 10",
            10,
        ),
        (
            "order-by-expr-limit",
            "MATCH (i:Item) RETURN i.seq AS k ORDER BY k + 1 LIMIT 10",
            10,
        ),
    ];
    let mut unbounded = Vec::new();
    for (tag, q, bound) in SHAPES {
        let (r, p) = match s.query_with(q).param("n", Value::Int(10)).profile().await {
            Ok(v) => v,
            Err(e) => {
                let plain = s.query_with(q).param("n", Value::Int(10)).fetch_all().await;
                eprintln!(
                    "F1 fetch {tag:22} PROFILE ERROR: {e} | fetch_all: {:?}",
                    plain.map(|r| r.rows().len())
                );
                unbounded.push(*tag);
                continue;
            }
        };
        let sorts: Vec<(String, usize)> = p
            .runtime_stats
            .iter()
            .filter(|o| o.operator.starts_with("SortExec"))
            .map(|o| {
                let rows = o
                    .actual_rows
                    .unwrap_or_else(|| panic!("{} reports no row count", o.operator));
                (o.operator.clone(), rows)
            })
            .collect();
        eprintln!("F1 fetch {tag:22} rows={} sorts={sorts:?}", r.rows().len());
        if sorts.iter().any(|(_, n)| n > bound) {
            let ops: Vec<String> = p
                .runtime_stats
                .iter()
                .map(|o| format!("{}:{:?}", o.operator, o.actual_rows))
                .collect();
            eprintln!("    ops: {ops:?}");
            unbounded.push(*tag);
        }
    }
    assert!(
        unbounded.is_empty(),
        "F1: ORDER BY … LIMIT shapes that sort the whole input: {unbounded:?}"
    );
    Ok(())
}

/// M1: OPTIONAL MATCH wrapper row counts, and the Locy profile path.
/// M2: operator time summed over the tree vs the query's wall time — a sum
/// above the wall time on a single-partition pipeline is double counting.

// ---------------------------------------------------------------- timing

/// Release-mode timing of the #360 and #361 repro shapes at `N` and `8N`:
/// wall time (median of five), peak reserved memory and plan count.
///
/// A probe, not a gate: it asserts only that the answers are right, and
/// prints the measurements for the before/after record. Ignored because a
/// debug build makes its numbers meaningless and 16k items take a while to
/// load; the nightly ignored-test sweep still runs it, so a hang or a rotted
/// API surfaces there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "release-mode timing probe; run with --cargo-profile release --run-ignored all"]
async fn k4_release_timing_probe() -> Result<()> {
    const SHAPES: &[(&str, &str)] = &[
        (
            "#360 not-exists",
            "MATCH (i:Item) WHERE NOT EXISTS { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } \
             RETURN count(*) AS n",
        ),
        (
            "#361 skip-limit",
            "MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k SKIP 64 LIMIT 65",
        ),
    ];
    for n in [2_000i64, 16_000] {
        let db = items_with_members(n).await?;
        db.flush().await?;
        let s = db.session();
        for (tag, q) in SHAPES {
            let mut times = Vec::new();
            let mut peak = 0usize;
            let mut plans = 0u64;
            let mut rows = 0usize;
            for _ in 0..5 {
                let started = std::time::Instant::now();
                let (r, p) = s.query_with(q).profile().await?;
                times.push(started.elapsed().as_secs_f64() * 1000.0);
                peak = peak.max(p.peak_memory_bytes);
                plans = p.physical_plans;
                rows = r.rows().len();
                if tag.starts_with("#360") {
                    let want = (0..n).filter(|k| membership(*k) < 2).count() as i64;
                    assert_eq!(r.rows()[0].get::<i64>("n")?, want);
                }
            }
            times.sort_by(f64::total_cmp);
            eprintln!(
                "K4 timing N={n:6} {tag:16} median {:9.2} ms  peak {:10} B  plans {plans:6}  rows {rows}",
                times[2], peak
            );
        }
    }
    Ok(())
}
