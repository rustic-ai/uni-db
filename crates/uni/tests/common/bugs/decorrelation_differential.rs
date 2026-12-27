// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Differential for subquery decorrelation (#360, K4 of the 2026-12-19 RFC).
//!
//! Every shape runs twice on the same data: once with the decorrelation pass
//! (one plan, `SubqueryJoinExec`) and once without it (the body executed per
//! outer row). The two answers must be the same bag of rows. Any disagreement
//! blocks the rewrite for that shape, so the test fails rather than reports.
//!
//! The graphs are random but seeded, and built to hit the cases a join gets
//! wrong and a per-row loop does not: NULL properties on both endpoints and on
//! edges, duplicate outer rows, self-loops, parallel edges, nodes with no
//! edges, an outer row whose anchor is NULL (`OPTIONAL MATCH`), and empty
//! answers. Each graph is checked committed and flushed, committed and
//! unflushed, and inside a transaction holding uncommitted writes the
//! subquery body must see.
//!
//! The comparison is only meaningful if the two runs took different paths, so
//! every accepted shape also asserts the decorrelated run executed no per-row
//! subquery and the per-row run executed at least one; a shape the pass is
//! expected to decline asserts it still answers per row on both runs.
//!
//! `COLLECT {}` and `collect()` lists are compared as multisets: neither
//! form orders its list without an `ORDER BY`, and the joined body may visit
//! a key's rows in a different order from the per-row body.

use anyhow::{Result, anyhow};
use uni_db::{DataType, Uni, UniConfig, Value};
use uni_query::query::decorrelate::set_subquery_decorrelation;

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// A 64-bit LCG: deterministic across platforms and runs.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// An integer literal in `0..range`, or `null` one time in `null_in`.
    fn int_or_null(&mut self, range: u64, null_in: u64) -> String {
        if self.below(null_in) == 0 {
            "null".to_string()
        } else {
            self.below(range).to_string()
        }
    }
}

/// Builds a random graph: `A` nodes (`x`), `B` nodes (`y`), and `R` / `S`
/// edges (`w`) among them, with self-loops and parallel edges.
async fn random_graph(seed: u64, n_a: u64, n_b: u64, n_edges: u64) -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    db.schema()
        .label("A")
        .property("k", DataType::Int64)
        .property_nullable("x", DataType::Int64)
        .done()
        .label("B")
        .property("k", DataType::Int64)
        .property_nullable("y", DataType::Int64)
        .done()
        .edge_type("R", &["A", "B"], &["A", "B"])
        .property_nullable("w", DataType::Int64)
        .done()
        .edge_type("S", &["A"], &["A", "B"])
        .property_nullable("w", DataType::Int64)
        .done()
        .apply()
        .await?;
    let mut rng = Lcg(seed);
    let tx = db.session().tx().await?;
    for k in 0..n_a {
        let x = rng.int_or_null(5, 6);
        tx.execute(&format!("CREATE (:A {{k: {k}, x: {x}}})"))
            .await?;
    }
    for k in 0..n_b {
        let y = rng.int_or_null(5, 6);
        tx.execute(&format!("CREATE (:B {{k: {k}, y: {y}}})"))
            .await?;
    }
    for _ in 0..n_edges {
        let ty = if rng.below(3) == 0 { "S" } else { "R" };
        let src = rng.below(n_a);
        let w = rng.int_or_null(4, 5);
        // One edge in six is a self-loop on an `A`; the rest end on an `A`
        // or a `B`. Repeats of a pair are parallel edges.
        let stmt = match (rng.below(6), ty) {
            (0, _) => format!("MATCH (s:A {{k: {src}}}) CREATE (s)-[:{ty} {{w: {w}}}]->(s)"),
            (1 | 2, _) => {
                let dst = rng.below(n_a);
                format!(
                    "MATCH (s:A {{k: {src}}}), (d:A {{k: {dst}}}) CREATE (s)-[:{ty} {{w: {w}}}]->(d)"
                )
            }
            _ => {
                let dst = rng.below(n_b);
                format!(
                    "MATCH (s:A {{k: {src}}}), (d:B {{k: {dst}}}) CREATE (s)-[:{ty} {{w: {w}}}]->(d)"
                )
            }
        };
        tx.execute(&stmt).await?;
    }
    tx.commit().await?;
    Ok(db)
}

/// Whether the pass must accept a shape (one plan, no per-row execution).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Expect {
    Joined,
    PerRow,
}

/// Every shape the differential runs. The `PerRow` entries are shapes the
/// pass declines; they are here so a future widening of the pass is checked
/// by the same differential before it can change an answer.
const SHAPES: &[(&str, &str, Expect)] = &[
    (
        "exists-edge-filter",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(:B) WHERE r.w >= 1 } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "not-exists-edge-filter",
        "MATCH (a:A) WHERE NOT EXISTS { MATCH (a)-[r:R]->(:B) WHERE r.w >= 1 } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "exists-incoming-any-type",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)<-[]-(m) } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "exists-undirected-endpoint-prop",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[:S]-(m:A) WHERE m.x = 2 } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "exists-self-loop",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R|S]->(a) } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "exists-braces-pattern",
        "MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:A) } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "exists-in-projection",
        "MATCH (a:A) RETURN a.k AS k, EXISTS { MATCH (a)-[:S]->(:B) } AS e",
        Expect::Joined,
    ),
    (
        "exists-or-other-predicate",
        "MATCH (a:A) WHERE a.x = 1 OR EXISTS { MATCH (a)-[:R]->(b:B) WHERE b.y IS NULL } RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "count-in-projection-multi-edges",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (a)-[:R]->() } AS c",
        Expect::Joined,
    ),
    (
        "count-in-filter",
        "MATCH (a:A) WHERE COUNT { MATCH (a)-[r:R|S]->(:A) WHERE r.w IS NOT NULL } >= 2 RETURN a.k AS k",
        Expect::Joined,
    ),
    (
        "count-two-hops",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (a)-[:R]->(m:A)-[:S]->(z) } AS c",
        Expect::Joined,
    ),
    (
        "count-two-anchors",
        "MATCH (a:A), (b:A) WHERE a.k < 4 AND b.k < 4 RETURN a.k AS ka, b.k AS kb, COUNT { MATCH (a)-[:R|S]->(b) } AS c",
        Expect::Joined,
    ),
    (
        "count-join-key-on-outer-expr",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (o:A) WHERE o.x = a.x + 1 } AS c",
        Expect::Joined,
    ),
    (
        "count-with-param",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (a)-[r:R]->(b) WHERE r.w = $w } AS c",
        Expect::Joined,
    ),
    (
        "collect-edge-values-with-nulls",
        "MATCH (a:A) RETURN a.k AS k, COLLECT { MATCH (a)-[r:R]->(b) RETURN r.w } AS ws",
        Expect::Joined,
    ),
    (
        "collect-endpoint-values",
        "MATCH (a:A) RETURN a.k AS k, COLLECT { MATCH (a)-[:S]->(b:B) RETURN b.y + 1 } AS ys",
        Expect::Joined,
    ),
    (
        "call-count",
        "MATCH (a:A) CALL { WITH a MATCH (a)-[r:R]->(b) RETURN count(b) AS c } RETURN a.k AS k, c",
        Expect::Joined,
    ),
    (
        "call-count-and-collect-non-null",
        "MATCH (a:A) CALL { WITH a MATCH (a)-[r:R|S]->(b) RETURN count(r.w) AS c, collect(r.w) AS ws } RETURN a.k AS k, c, ws",
        Expect::Joined,
    ),
    (
        "duplicate-outer-rows",
        "UNWIND [1, 2, 2] AS rep MATCH (a:A) WHERE a.k < 5 RETURN rep, a.k AS k, COUNT { MATCH (a)-[:R]->() } AS c",
        Expect::Joined,
    ),
    (
        "optional-null-anchor",
        "MATCH (a:A) OPTIONAL MATCH (a)-[:S]->(m:B) WHERE m.y = 4 \
         RETURN a.k AS k, m.k AS mk, COUNT { MATCH (m)<-[:R]-() } AS c, EXISTS { MATCH (m)<-[:R]-() } AS e",
        Expect::Joined,
    ),
    (
        "empty-answer",
        "MATCH (a:A) WHERE a.k < 0 RETURN a.k AS k, COUNT { MATCH (a)-[:R]->() } AS c",
        Expect::Joined,
    ),
    (
        "order-by-subquery-alias-limit",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (a)-[:R]->() } AS c ORDER BY c DESC, k LIMIT 5",
        Expect::Joined,
    ),
    // Declined: the body reads the outer row beyond identity and equality.
    (
        "declined-correlated-comparison",
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.w > a.x } RETURN a.k AS k",
        Expect::PerRow,
    ),
    (
        "declined-labelled-anchor",
        "MATCH (a:A) RETURN a.k AS k, COUNT { MATCH (a:A)-[:R]->() } AS c",
        Expect::PerRow,
    ),
    (
        "declined-variable-length",
        "MATCH (a:A) WHERE a.k < 6 RETURN a.k AS k, COUNT { MATCH (a)-[:R*1..2]->() } AS c",
        Expect::PerRow,
    ),
];

/// A value with every list sorted, so list order cannot decide equality.
fn canonical(v: &Value) -> String {
    match v {
        Value::List(items) => {
            let mut parts: Vec<String> = items.iter().map(canonical).collect();
            parts.sort();
            format!("[{}]", parts.join(","))
        }
        other => format!("{other:?}"),
    }
}

fn bag(rows: &[uni_db::Row]) -> Vec<String> {
    let mut out: Vec<String> = rows
        .iter()
        .map(|r| {
            r.values()
                .iter()
                .map(canonical)
                .collect::<Vec<_>>()
                .join(" | ")
        })
        .collect();
    out.sort();
    out
}

/// Where a shape is evaluated.
enum Ctx<'a> {
    Session(&'a Uni),
    Tx(&'a uni_db::Transaction),
}

async fn run(ctx: &Ctx<'_>, q: &str) -> Result<(Vec<String>, u64, u64)> {
    let r = match ctx {
        Ctx::Session(db) => {
            db.session()
                .query_with(q)
                .param("w", Value::Int(1))
                .fetch_all()
                .await?
        }
        Ctx::Tx(tx) => {
            tx.query_with(q)
                .param("w", Value::Int(1))
                .fetch_all()
                .await?
        }
    };
    Ok((
        bag(r.rows()),
        r.metrics().subquery_executions,
        r.metrics().physical_plans,
    ))
}

/// Runs every shape both ways in `ctx`; returns the disagreements.
async fn compare_all(ctx: &Ctx<'_>, label: &str) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    for (tag, q, expect) in SHAPES {
        set_subquery_decorrelation(true);
        let joined = run(ctx, q).await;
        set_subquery_decorrelation(false);
        let per_row = run(ctx, q).await;
        set_subquery_decorrelation(true);
        let (joined, per_row) = match (joined, per_row) {
            (Ok(j), Ok(p)) => (j, p),
            (j, p) => {
                failures.push(format!(
                    "{label} {tag}: error joined={:?} per_row={:?}",
                    j.err(),
                    p.err()
                ));
                continue;
            }
        };
        if joined.0 != per_row.0 {
            failures.push(format!(
                "{label} {tag}: ANSWERS DIFFER\n    joined ({}) = {:?}\n    per-row ({}) = {:?}",
                joined.0.len(),
                joined.0,
                per_row.0.len(),
                per_row.0
            ));
            continue;
        }
        let path_ok = match expect {
            // The per-row run must have executed per row (or had no rows to
            // execute for), and the joined run never.
            Expect::Joined => joined.1 == 0 && (per_row.1 > 0 || per_row.0.is_empty()),
            Expect::PerRow => joined.1 == per_row.1,
        };
        if !path_ok {
            failures.push(format!(
                "{label} {tag}: expected {expect:?}, subquery_executions joined={} per_row={} \
                 (plans joined={} per_row={})",
                joined.1, per_row.1, joined.2, per_row.2
            ));
        }
        eprintln!(
            "{label:28} {tag:36} rows={:3} exec joined={:3} per_row={:3} plans joined={:3} per_row={:3}",
            joined.0.len(),
            joined.1,
            per_row.1,
            joined.2,
            per_row.2
        );
    }
    Ok(failures)
}

/// The differential over seeded random graphs, in three storage states and
/// inside a transaction with uncommitted writes.
#[tokio::test(flavor = "multi_thread")]
async fn decorrelated_subqueries_match_per_row_evaluation() -> Result<()> {
    let mut failures = Vec::new();
    for seed in [7u64, 1_234, 99_991] {
        let db = random_graph(seed, 14, 6, 40).await?;
        failures.extend(compare_all(&Ctx::Session(&db), &format!("seed={seed} unflushed")).await?);

        db.flush().await?;
        // More writes after the flush: answers now read L1 and L0 together.
        let tx = db.session().tx().await?;
        tx.execute("MATCH (a:A {k: 0}), (b:B {k: 1}) CREATE (a)-[:R {w: 3}]->(b)")
            .await?;
        tx.execute("MATCH (a:A {k: 2}) CREATE (a)-[:S {w: null}]->(a)")
            .await?;
        tx.commit().await?;
        failures.extend(compare_all(&Ctx::Session(&db), &format!("seed={seed} L1+L0")).await?);

        // Uncommitted writes the body must see: new edges, a new node, and a
        // deleted edge, all visible only inside this transaction.
        let tx = db.session().tx().await?;
        tx.execute("MATCH (a:A {k: 1}), (b:B {k: 0}) CREATE (a)-[:R {w: 2}]->(b)")
            .await?;
        tx.execute("CREATE (n:A {k: 100, x: 1})").await?;
        tx.execute(
            "MATCH (n:A {k: 100}), (a:A {k: 3}) CREATE (n)-[:S {w: 1}]->(a), (n)-[:S {w: 1}]->(a)",
        )
        .await?;
        tx.execute("MATCH (:A {k: 4})-[r:R]->() WITH r LIMIT 1 DELETE r")
            .await?;
        failures.extend(compare_all(&Ctx::Tx(&tx), &format!("seed={seed} tx")).await?);
        tx.rollback();
    }
    if !failures.is_empty() {
        return Err(anyhow!(
            "decorrelation differential: {} disagreement(s)\n{}",
            failures.len(),
            failures.join("\n")
        ));
    }
    Ok(())
}

/// The plan-shape proof for `SubqueryJoinExec`, with its negative twin: an
/// accepted body runs the join; a declined one keeps the per-row path.
#[tokio::test(flavor = "multi_thread")]
async fn a_one_hop_exists_runs_the_subquery_join() -> Result<()> {
    let db = random_graph(5, 8, 4, 16).await?;
    let session = db.session();
    crate::plan_shape::assert_plan_uses(
        &session,
        "MATCH (a:A) WHERE NOT EXISTS { MATCH (a)-[r:R]->(:B) WHERE r.w >= 0 } RETURN a.k",
        "SubqueryJoinExec",
    )
    .await;
    crate::plan_shape::assert_plan_avoids(
        &session,
        "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.w > a.x } RETURN a.k",
        "SubqueryJoinExec",
    )
    .await;
    Ok(())
}

/// Every decline is reported: EXPLAIN lists it, and the query's
/// `rewrites_declined` counts it by reason.
#[tokio::test(flavor = "multi_thread")]
async fn a_declined_decorrelation_is_reported() -> Result<()> {
    let db = random_graph(11, 6, 3, 10).await?;
    let session = db.session();
    let q = "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.w > a.x } RETURN a.k";
    let explain = session.query_with(q).explain().await?;
    assert!(
        explain
            .warnings
            .iter()
            .any(|w| w.contains("decorrelate.correlated_predicate")),
        "EXPLAIN warnings: {:?}",
        explain.warnings
    );
    let r = session.query(q).await?;
    assert_eq!(
        r.metrics()
            .rewrites_declined_by_reason
            .get("decorrelate.correlated_predicate"),
        Some(&1),
        "by reason: {:?}",
        r.metrics().rewrites_declined_by_reason
    );
    assert!(r.metrics().rewrites_declined >= 1);

    // An accepted body declines nothing of its own, and EXPLAIN shows the
    // join it will run.
    let q = "MATCH (a:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.w > 0 } RETURN a.k";
    let explain = session.query_with(q).explain().await?;
    assert!(
        !explain.warnings.iter().any(|w| w.contains("decorrelate.")),
        "{:?}",
        explain.warnings
    );
    assert!(
        explain.plan_text.contains("SubqueryJoin"),
        "{}",
        explain.plan_text
    );
    let r = session.query(q).await?;
    assert!(
        !r.metrics()
            .rewrites_declined_by_reason
            .keys()
            .any(|k| k.starts_with("decorrelate.")),
        "{:?}",
        r.metrics().rewrites_declined_by_reason
    );
    Ok(())
}

/// EXPLAIN names a filtered property with no index (`NoIndexForFilter`).
#[tokio::test(flavor = "multi_thread")]
async fn explain_warns_about_a_filter_no_index_serves() -> Result<()> {
    let db = random_graph(3, 4, 2, 4).await?;
    let explain = db
        .session()
        .query_with("MATCH (a:A) WHERE a.x = 3 RETURN a.k")
        .explain()
        .await?;
    assert!(
        explain
            .warnings
            .iter()
            .any(|w| w.contains("No index available for filter on A.x")),
        "{:?}",
        explain.warnings
    );
    Ok(())
}
