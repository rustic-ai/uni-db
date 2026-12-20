// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The plan-scaling gate (K4, §6.4 of the 2026-12-19 remediation RFC).
//!
//! The perf gate runs fixed queries at fixed sizes, and the plan-shape gate
//! proves an operator appears; neither notices a plan whose *shape* depends
//! on the data — a subquery planned once per outer row, a sort that keeps
//! every row under a `LIMIT`. This gate runs each registered shape at `N` and
//! at `8N` and asserts, from PROFILE and the query's metrics:
//!
//! - `physical_plans` is the same at both sizes (no per-row planning);
//! - with a `LIMIT`, every `SortExec` emits at most `skip + fetch` rows;
//! - peak reserved memory grows at most 3x while the data grows 8x, for a
//!   shape whose state is bounded; a shape that must hold one entry per outer
//!   row (it returns one row per outer row, which counts against the pool, or
//!   builds a hash table keyed per anchor) says so with [`Memory::PerRow`] and
//!   its reason, and is held to linear growth (at most 1.5x the data's), which
//!   still catches a quadratic one;
//! - every declined rewrite's reason is in the shape's expected list, so a
//!   new decline (an optimization quietly falling back) fails here.
//!
//! Shapes start from the `audit_f1_*` probes of #360 / #361. The list is
//! ratcheted like `registry::MAX_UNPROVEN`: [`MIN_SHAPES`] may only go up, so a
//! shape can be added and never dropped to make the gate pass.

use std::collections::BTreeSet;

use anyhow::{Result, anyhow};
use uni_db::{DataType, Uni, UniConfig, Value};

/// The ratchet: the number of registered shapes. **May only ever go up.**
pub const MIN_SHAPES: usize = 18;

/// The outer sizes compared.
const N: i64 = 128;
const SCALE: i64 = 8;

/// One registered shape.
struct Shape {
    tag: &'static str,
    query: &'static str,
    /// `skip + fetch` when the query has a `LIMIT`.
    limit_total: Option<usize>,
    /// Reason codes this shape may decline; any other fails the gate.
    allowed_declines: &'static [&'static str],
    /// How its peak memory may grow from `N` to `8N`.
    memory: Memory,
}

/// The memory a shape may hold as its outer input grows.
#[derive(Clone, Copy, Debug)]
enum Memory {
    /// Bounded state: at most 3x for 8x the data.
    Bounded,
    /// One entry per outer row, for the stated reason: at most linear.
    PerRow(&'static str),
}

const RETURNS_EACH_ROW: &str = "returns one row per outer row; the result counts against the pool";
const JOIN_PER_ANCHOR: &str =
    "returns one row per outer row and builds the subquery join's table, one key per anchor";
const OPTIONAL_BARRIER: &str = "OptionalFilterExec keeps one key per source group to end of stream (a documented semantic barrier)";

const SHAPES: &[Shape] = &[
    // ── #360: correlated subqueries (audit_f1_subquery_shapes_plan_per_row) ──
    Shape {
        tag: "not-exists-edge-filter",
        query: "MATCH (i:Item) WHERE NOT EXISTS { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "count-subquery-match",
        query: "MATCH (i:Item) WHERE COUNT { MATCH (i)-[r:MEMBER]->(:Tag) WHERE r.pos >= 0 } = 0 RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "count-subquery-pattern",
        query: "MATCH (i:Item) RETURN i.seq AS k, COUNT { (i)-[:MEMBER]->(:Tag) } AS c",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "count-join-shape",
        query: "MATCH (i:Item) WHERE COUNT { MATCH (o:Item) WHERE o.seq = i.seq + 1 } > 0 RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "exists-join-shape",
        query: "MATCH (i:Item) WHERE EXISTS { MATCH (o:Item) WHERE o.seq = i.seq + 1 } RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(RETURNS_EACH_ROW),
    },
    Shape {
        tag: "collect-subquery",
        query: "MATCH (i:Item) RETURN i.seq AS k, COLLECT { MATCH (i)-[r:MEMBER]->(t:Tag) RETURN r.pos } AS c",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "pattern-comprehension",
        query: "MATCH (i:Item) RETURN i.seq AS k, [(i)-[r:MEMBER]->(t:Tag) WHERE r.pos >= 0 | r.pos] AS c",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(RETURNS_EACH_ROW),
    },
    Shape {
        tag: "pattern-comprehension-size",
        query: "MATCH (i:Item) RETURN i.seq AS k, size([(i)-[:MEMBER]->(t:Tag) | t]) AS c",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(RETURNS_EACH_ROW),
    },
    Shape {
        tag: "exists-braces-pattern",
        query: "MATCH (i:Item) WHERE EXISTS { (i)-[:MEMBER]->(:Tag) } RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "pattern-predicate",
        query: "MATCH (i:Item) WHERE (i)-[:MEMBER]->(:Tag) RETURN i.seq AS k",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(RETURNS_EACH_ROW),
    },
    Shape {
        tag: "call-subquery",
        query: "MATCH (i:Item) CALL { WITH i MATCH (i)-[r:MEMBER]->(t:Tag) RETURN count(t) AS c } RETURN i.seq AS k, c",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(JOIN_PER_ANCHOR),
    },
    Shape {
        tag: "optional-match",
        query: "MATCH (i:Item) OPTIONAL MATCH (i)-[r:MEMBER]->(t:Tag) WHERE r.pos >= 0 RETURN i.seq AS k, t.t AS t",
        limit_total: None,
        allowed_declines: &[],
        memory: Memory::PerRow(OPTIONAL_BARRIER),
    },
    // ── #361: fetch pushdown (audit_f1_fetch_pushdown_shapes) ──
    Shape {
        tag: "order-limit",
        query: "MATCH (i:Item) RETURN i.seq AS k ORDER BY k LIMIT 10",
        limit_total: Some(10),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
    Shape {
        tag: "skip-limit",
        query: "MATCH (i:Item) RETURN i.seq AS k, i.name AS name ORDER BY k SKIP 64 LIMIT 65",
        limit_total: Some(129),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
    Shape {
        tag: "limit-param",
        query: "MATCH (i:Item) RETURN i.seq AS k ORDER BY k LIMIT $n",
        limit_total: Some(10),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
    Shape {
        tag: "with-order-limit",
        query: "MATCH (i:Item) WITH i ORDER BY i.seq LIMIT 10 RETURN i.seq AS k",
        limit_total: Some(10),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
    Shape {
        tag: "distinct-order-limit",
        query: "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY k LIMIT 10",
        limit_total: Some(10),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
    Shape {
        tag: "order-by-expr-limit",
        query: "MATCH (i:Item) RETURN i.seq AS k ORDER BY k + 1 LIMIT 10",
        limit_total: Some(10),
        allowed_declines: &[],
        memory: Memory::Bounded,
    },
];

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// `n` items (`seq` a permutation of `0..n`), one tag, and item `k` holding
/// `k % 4` membership edges of mixed `pos` (the #360 fixture), flushed.
async fn fixture(n: i64) -> Result<Uni> {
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
    tx.execute(&format!(
        "UNWIND range(0, {last}) AS x WITH (x * 2654435761) % {n} AS s \
         CREATE (:Item {{seq: s, name: 'name-' + toString(s)}})",
        last = n - 1
    ))
    .await?;
    tx.execute("CREATE (:Tag {t: 1})").await?;
    tx.execute(
        "MATCH (i:Item), (t:Tag) WHERE i.seq % 4 = 1 OR i.seq % 4 = 3 \
         CREATE (i)-[:MEMBER {pos: -1}]->(t)",
    )
    .await?;
    tx.execute("MATCH (i:Item), (t:Tag) WHERE i.seq % 4 >= 2 CREATE (i)-[:MEMBER {pos: 5}]->(t)")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// What one run of a shape reports.
struct Measure {
    plans: u64,
    peak: usize,
    sort_rows: Vec<usize>,
    declines: BTreeSet<String>,
}

async fn measure(db: &Uni, query: &str) -> Result<Measure> {
    let session = db.session();
    let (result, profile) = session
        .query_with(query)
        .param("n", Value::Int(10))
        .profile()
        .await?;
    Ok(Measure {
        plans: profile.physical_plans,
        peak: profile.peak_memory_bytes,
        sort_rows: profile
            .runtime_stats
            .iter()
            .filter(|s| s.operator.starts_with("SortExec"))
            .map(|s| {
                s.actual_rows
                    .unwrap_or_else(|| panic!("{} reports no row count", s.operator))
            })
            .collect(),
        declines: result
            .metrics()
            .rewrites_declined_by_reason
            .keys()
            .cloned()
            .collect(),
    })
}

/// The registered list only grows.
#[test]
fn scaling_shapes_only_ratchet_up() {
    assert!(
        SHAPES.len() >= MIN_SHAPES,
        "{} shapes registered, below the ratchet of {MIN_SHAPES}: a shape was removed",
        SHAPES.len()
    );
    assert_eq!(
        SHAPES.len(),
        MIN_SHAPES,
        "a shape was added: raise MIN_SHAPES to {} in the same change",
        SHAPES.len()
    );
    let tags: BTreeSet<&str> = SHAPES.iter().map(|s| s.tag).collect();
    assert_eq!(tags.len(), SHAPES.len(), "shape tags must be unique");
}

/// Every shape keeps its plan count, bounds its sorts and memory, and
/// declines only what it is expected to, from `N` to `8N`.
#[tokio::test(flavor = "multi_thread")]
async fn plans_scale_from_n_to_8n() -> Result<()> {
    let small = fixture(N).await?;
    let large = fixture(N * SCALE).await?;
    let mut failures = Vec::new();
    for shape in SHAPES {
        let a = measure(&small, shape.query).await?;
        let b = measure(&large, shape.query).await?;
        eprintln!(
            "scaling {:28} plans {:3} -> {:3} | peak {:9} -> {:9} B | sorts {:?} -> {:?} | declined {:?}",
            shape.tag, a.plans, b.plans, a.peak, b.peak, a.sort_rows, b.sort_rows, b.declines
        );
        if a.plans != b.plans {
            failures.push(format!(
                "{}: physical_plans {} at N={N} but {} at N={}",
                shape.tag,
                a.plans,
                b.plans,
                N * SCALE
            ));
        }
        if let Some(total) = shape.limit_total
            && let Some(rows) = b.sort_rows.iter().find(|&&r| r > total)
        {
            failures.push(format!(
                "{}: a SortExec emitted {rows} rows under LIMIT (skip+fetch = {total})",
                shape.tag
            ));
        }
        // A floor keeps fixed overheads (a few KiB) from turning noise into a
        // ratio.
        let base = a.peak.max(16 * 1024);
        let (bound, what) = match shape.memory {
            Memory::Bounded => (base * 3, "> 3x for bounded state".to_string()),
            Memory::PerRow(why) => (base * (SCALE as usize) * 3 / 2, format!("> linear ({why})")),
        };
        if b.peak > bound {
            failures.push(format!(
                "{}: peak memory {} B at N={N} but {} B at N={} ({what})",
                shape.tag,
                a.peak,
                b.peak,
                N * SCALE
            ));
        }
        let allowed: BTreeSet<String> = shape
            .allowed_declines
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let unexpected: Vec<&String> = a
            .declines
            .union(&b.declines)
            .filter(|d| !allowed.contains(*d))
            .collect();
        if !unexpected.is_empty() {
            failures.push(format!(
                "{}: unexpected declined rewrites {unexpected:?}",
                shape.tag
            ));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow!(
            "plan-scaling gate: {} failure(s)\n{}",
            failures.len(),
            failures.join("\n")
        ))
    }
}
