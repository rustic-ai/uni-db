// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! E2E regression: `UNWIND [{nid: ..., ...}, ...] AS u MATCH (n:L)
//! WHERE id(n) = u.nid SET ...` must push the UNWIND's `nid` values into
//! the scan as a `_vid IN (...)` filter — same behavior as the param
//! form `UNWIND $list AS u`.
//!
//! Before the fix at df_planner.rs's `materialize_unwind_source_field`
//! Expr::List branch, the inlined-literal form bailed and emitted a
//! CrossJoin → Filter over a full GraphScanExec scan of all label rows.
//! Unit tests in `crates/uni-query/src/query/df_planner.rs` pin the
//! exact code path; this test pins the end-user contract via `.profile()`.

use anyhow::Result;
use std::collections::HashMap;
use uni_db::{DataType, Uni, Value};

/// With N=200 Entity rows pre-loaded and an inlined `UNWIND` of 3 map
/// literals, the SET must touch only the 3 targeted vertices. Pre-fix,
/// `GraphScanExec.actual_rows` was 200 (full scan); post-fix it should
/// be at most a small constant (the IN-list-filtered scan output).
#[tokio::test]
async fn inlined_unwind_map_literals_push_to_scan_filter() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Entity")
        .property("entity_id", DataType::String)
        .property_nullable("frequency", DataType::Int64)
        .property_nullable("confidence", DataType::Float64)
        .done()
        .apply()
        .await?;

    // Bulk-insert 200 Entity rows so a full scan is clearly distinct
    // from a pushed-down 3-row lookup.
    const N: usize = 200;
    let vids: Vec<i64> = {
        let tx = db.session().tx().await?;
        let rows: Vec<uni_common::Properties> = (0..N)
            .map(|i| {
                let mut h: HashMap<String, Value> = HashMap::new();
                h.insert("entity_id".into(), Value::String(format!("e{i}")));
                h.insert("frequency".into(), Value::Int(0));
                h.insert("confidence".into(), Value::Float(0.0));
                h
            })
            .collect();
        let inserted = tx.bulk_insert_vertices("Entity", rows).await?;
        tx.commit().await?;
        inserted.into_iter().map(|v| v.as_u64() as i64).collect()
    };

    // Inlined UNWIND with 3 map literals. Pre-fix, the planner fails
    // to extract the nid values at plan time and falls back to full
    // scan + post-join Filter.
    let v0 = vids[10];
    let v1 = vids[100];
    let v2 = vids[150];

    let tx = db.session().tx().await?;
    let (_res, profile) = tx
        .execute_with(&format!(
            "UNWIND [{{nid: {v0}, f: 7, c: 0.7}}, {{nid: {v1}, f: 8, c: 0.8}}, {{nid: {v2}, f: 9, c: 0.9}}] AS u \
             MATCH (n:Entity) WHERE id(n) = u.nid \
             SET n.frequency = u.f, n.confidence = u.c"
        ))
        .profile()
        .await?;
    tx.commit().await?;

    // Find the GraphScanExec operator and assert its output is bounded.
    // If pushdown failed (the bug), this is N=200; if pushdown fired
    // it's at most a handful of rows (IN-list applied at scan time).
    let scan_op = profile
        .runtime_stats
        .iter()
        .find(|op| op.operator == "GraphScanExec")
        .expect("plan should contain a GraphScanExec");
    let scan_rows = scan_op.actual_rows.expect("GraphScanExec rows measured");

    assert!(
        scan_rows <= 10,
        "expected GraphScanExec to emit at most 10 rows after pushdown, \
         got {} rows out of {N} — the IN-list pushdown for inlined \
         UNWIND of map literals is broken (see df_planner.rs \
         `materialize_unwind_source_field`'s Expr::List branch)",
        scan_rows
    );

    // Sanity-check that the SET actually applied to the 3 targeted rows.
    let r = db
        .session()
        .query(&format!(
            "MATCH (n:Entity) WHERE id(n) IN [{v0}, {v1}, {v2}] \
             RETURN n.frequency AS f ORDER BY f"
        ))
        .await?;
    assert_eq!(r.rows().len(), 3);
    assert_eq!(r.rows()[0].get::<i64>("f")?, 7);

    Ok(())
}

/// A vertex looked up by an unwound id is looked up whatever follows it.
///
/// The ids reached the scan only when no pattern came after: with a hop from
/// the vertex, each statement read every vertex of the graph.
#[tokio::test]
async fn ids_reach_the_scan_below_a_later_pattern() -> Result<()> {
    const N: usize = 200;
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Entity")
        .property("k", DataType::Int64)
        .done()
        .edge_type("NEXT", &["Entity"], &["Entity"])
        .property_nullable("w", DataType::Int64)
        .done()
        .apply()
        .await?;
    // A ring of a declared and of an undeclared type.
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "UNWIND range(0, {}) AS k CREATE (:Entity {{k: k}})",
        N - 1
    ))
    .await?;
    for edge_type in ["NEXT", "UNDECLARED"] {
        tx.execute(&format!(
            "MATCH (a:Entity), (b:Entity) WHERE b.k = (a.k + 1) % {N} \
             CREATE (a)-[:{edge_type} {{w: a.k}}]->(b)"
        ))
        .await?;
    }
    tx.commit().await?;

    // (statement after the UNWIND, what it returns for the vertex `k`)
    let start = "MATCH (n) WHERE id(n) = u.nid";
    let optional = "OPTIONAL MATCH (n) WHERE id(n) = u.nid";
    let next = |k: i64| k + 1;
    let shapes: Vec<(String, fn(i64) -> i64)> = vec![
        (format!("{start} RETURN u.k AS k, n.k AS v"), |k| k),
        (
            format!("{start} MATCH (n)-[:NEXT]->(m) RETURN u.k AS k, m.k AS v"),
            next,
        ),
        (
            format!("{optional} OPTIONAL MATCH (n)-[r:NEXT]->() RETURN u.k AS k, r.w AS v"),
            |k| k,
        ),
        (
            format!(
                "{optional} OPTIONAL MATCH (n)-[r:NEXT]->() WHERE id(r) = u.eid \
                 WITH u, r RETURN u.k AS k, r.w AS v"
            ),
            |k| k,
        ),
        (
            format!("{start} MATCH (n)-[:UNDECLARED]->(m) RETURN u.k AS k, m.k AS v"),
            next,
        ),
        (
            format!("{start} MATCH (n)-[:NEXT*2..2]->(m) RETURN u.k AS k, m.k AS v"),
            |k| k + 2,
        ),
        (
            format!("{start} MATCH p = (n)-[:NEXT]->(m) RETURN u.k AS k, nodes(p)[1].k AS v"),
            next,
        ),
        (
            format!("{start} MATCH (n)-[:NEXT]->()-[:NEXT]->(m) RETURN u.k AS k, m.k AS v"),
            |k| k + 2,
        ),
    ];
    let mut whole = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let session = db.session();
        let found = session
            .query("MATCH (n:Entity)-[r:NEXT]->() WHERE n.k IN [10, 100, 150] RETURN n.k AS k, id(n) AS nid, id(r) AS eid")
            .await?;
        let rows: Vec<Value> = found
            .rows()
            .iter()
            .map(|row| {
                let columns = found.columns().iter().cloned();
                Value::Map(columns.zip(row.values().iter().cloned()).collect())
            })
            .collect();
        assert_eq!(rows.len(), 3);
        for (shape, expected) in &shapes {
            let (result, profile) = session
                .query_with(&format!("UNWIND $rows AS u {shape}"))
                .param("rows", Value::List(rows.clone()))
                .profile()
                .await?;
            let mut got: Vec<(i64, i64)> = result
                .rows()
                .iter()
                .map(|row| Ok((row.get("k")?, row.get("v")?)))
                .collect::<uni_common::Result<_>>()?;
            got.sort_unstable();
            let want: Vec<(i64, i64)> = [10, 100, 150].map(|k| (k, expected(k))).to_vec();
            assert_eq!(got, want, "{shape} (flushed: {flushed})");
            let scanned: usize = profile
                .runtime_stats
                .iter()
                .filter(|op| op.operator == "GraphScanExec")
                .map(|op| op.actual_rows.expect("GraphScanExec rows measured"))
                .sum();
            if scanned > 10 {
                whole.push(format!("{shape} (flushed: {flushed}): {scanned}"));
            }
        }
    }
    assert!(
        whole.is_empty(),
        "read more than 10 of {N} vertices for 3 ids:\n{}",
        whole.join("\n")
    );
    Ok(())
}
