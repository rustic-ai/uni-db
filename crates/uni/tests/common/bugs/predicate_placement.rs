// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `WHERE` filters the rows its clause sees, wherever its variables were bound.
//!
//! The planner moves a conjunct into the scan or relationship step that binds
//! its variable. It looked that step up by name, so it also found the step of
//! an earlier `OPTIONAL MATCH` (which answers a filter with a NULL row instead
//! of none) and of an earlier variable that a `WITH` had dropped or renamed;
//! and it could decide a conjunct was handled where nothing applied it.
//!
//! The same laws over generated queries: `metamorphic::placement`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, IndexType, Uni, Value, VectorAlgo, VectorIndexCfg, VectorMetric};

/// Labels C, D and X with `x` and `y`; types RA, RB and RC, all with `w`.
///
/// `C {x: 1..2}`, `D {x: 1..3}`, `X {x: 5}`; `C1 -RA-> D1`, `C1 -RB-> D2`,
/// `C2 -RC-> D3`.
async fn fixture(declared: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declared {
        let mut schema = db.schema();
        for label in ["C", "D", "X"] {
            schema = schema
                .label(label)
                .property_nullable("x", DataType::Int64)
                .property_nullable("y", DataType::Int64)
                .done();
        }
        for ty in ["RA", "RB", "RC"] {
            schema = schema
                .edge_type(ty, &["C"], &["D"])
                .property_nullable("w", DataType::Int64)
                .done();
        }
        schema.apply().await?;
    }
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (c1:C {x: 1, y: 1}), (c2:C {x: 2, y: 9}), \
         (d1:D {x: 1, y: 1}), (d2:D {x: 2, y: 2}), (d3:D {x: 3, y: 4}), (:X {x: 5, y: 5}), \
         (c1)-[:RA {w: 1}]->(d1), (c1)-[:RB {w: 2}]->(d2), (c2)-[:RC {w: 3}]->(d3)",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

async fn sorted_rows(db: &Uni, query: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(query).await?;
    let mut rows: Vec<Vec<Value>> = result.rows().iter().map(|r| r.values().to_vec()).collect();
    rows.sort_by_key(|r| format!("{r:?}"));
    Ok(rows)
}

/// Runs each query on the declared and the schemaless graph, before and after
/// a flush, and lists every wrong answer.
async fn check(cases: &[(&str, &[&[Value]])]) -> Result<()> {
    check_on(&[true, false], cases).await
}

async fn check_on(graphs: &[bool], cases: &[(&str, &[&[Value]])]) -> Result<()> {
    let mut wrong = Vec::new();
    for &declared in graphs {
        let db = fixture(declared).await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for (query, want) in cases {
                let got = sorted_rows(&db, query).await;
                if !matches!(&got, Ok(rows) if rows.iter().map(Vec::as_slice).eq(want.iter().copied()))
                {
                    wrong.push(format!(
                        "declared {declared}, flushed {flushed}: {query}\n  got {got:?}, want {want:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

const fn int(i: i64) -> Value {
    Value::Int(i)
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

/// A row the predicate rejects is dropped, not null-extended by the scan.
#[tokio::test]
async fn where_on_an_earlier_optional_scan_drops_rows() -> Result<()> {
    check(&[
        (
            "OPTIONAL MATCH (n:C) MATCH (m:X) WHERE n.x > 1000 RETURN count(*)",
            &[&[int(0)]],
        ),
        (
            "OPTIONAL MATCH (n) MATCH (m:X) WHERE n.x > 1000 RETURN count(*)",
            &[&[int(0)]],
        ),
        // The scan narrowed to nothing emits a NULL row, which passes IS NULL.
        (
            "OPTIONAL MATCH (n:C) MATCH (m:X) WHERE n.x IS NULL RETURN count(*)",
            &[&[int(0)]],
        ),
        // Kept: the optional clause found nothing, so its row is NULL.
        (
            "OPTIONAL MATCH (n:C {x: 77}) MATCH (m:X) WHERE n.x IS NULL RETURN count(*)",
            &[&[int(1)]],
        ),
        // The mandatory side may still be filtered early.
        (
            "MATCH (c:C) OPTIONAL MATCH (n:D {x: 77}) MATCH (m:X) WHERE c.x = 1 RETURN c.x, n.x",
            &[&[int(1), Value::Null]],
        ),
    ])
    .await
}

/// The same for the target of an optional relationship.
#[tokio::test]
async fn where_on_an_earlier_optional_hop_drops_rows() -> Result<()> {
    const P: &str = "MATCH (a:C) OPTIONAL MATCH (a)-[r:RA]->(b:D) MATCH (m:X) WHERE";
    let q = |p: &str, r: &str| format!("{P} {p} RETURN {r}");
    check(&[
        (&q("b.x > 1000", "count(*)"), &[&[int(0)]]),
        (&q("b.x = 1", "a.x, b.x"), &[&[int(1), int(1)]]),
        (&q("b.x IS NULL", "a.x, b.x"), &[&[int(2), Value::Null]]),
        (&q("r.w > 1000", "count(*)"), &[&[int(0)]]),
        (&q("a.x = 2", "a.x, b.x"), &[&[int(2), Value::Null]]),
    ])
    .await
}

/// `type(r) = .. OR ..` narrows the types the pattern names.
#[tokio::test]
async fn type_disjunction_intersects_with_the_pattern() -> Result<()> {
    let (ra, rb) = (text("RA"), text("RB"));
    check(&[
        (
            "MATCH ()-[r:RA]->() WHERE type(r) = 'RA' OR type(r) = 'RB' RETURN type(r)",
            &[&[ra.clone()]],
        ),
        (
            "MATCH ()-[r:RC]->() WHERE type(r) = 'RA' OR type(r) = 'RB' RETURN type(r)",
            &[],
        ),
        (
            "MATCH ()-[r:RA|RC]->() WHERE (type(r) = 'RA' OR type(r) = 'RB') \
             AND (type(r) = 'RB' OR type(r) = 'RC') RETURN type(r)",
            &[],
        ),
        (
            "MATCH ()-[r]->() WHERE type(r) = 'RA' OR type(r) = 'RB' RETURN type(r)",
            &[&[ra.clone()], &[rb.clone()]],
        ),
        // On an earlier OPTIONAL MATCH it drops the rows of other types.
        (
            "MATCH (a:C) OPTIONAL MATCH (a)-[r]->(b) MATCH (m:X) \
             WHERE type(r) = 'RA' OR type(r) = 'RB' RETURN type(r)",
            &[&[ra.clone()], &[rb.clone()]],
        ),
    ])
    .await
}

/// `type(r) = .. OR ..` filters below whatever the `WITH` put in between.
#[tokio::test]
async fn type_disjunction_applies_after_with() -> Result<()> {
    for with in [
        "WITH r, count(*) AS c",
        "WITH r ORDER BY type(r) LIMIT 10",
        "WITH DISTINCT r",
        "WITH r",
        "UNWIND [1] AS u WITH r, u",
        "CALL { RETURN 1 AS one }",
    ] {
        let query = format!(
            "MATCH (a)-[r]->(b) {with} MATCH (x:X) \
             WHERE type(r) = 'RA' OR type(r) = 'RB' RETURN type(r) AS t"
        );
        check(&[(&query, &[&[text("RA")], &[text("RB")]])]).await?;
    }
    Ok(())
}

/// `n:A OR n:B` on an earlier OPTIONAL MATCH drops rows, and does not add a
/// NULL row for each label without nodes.
#[tokio::test]
async fn label_disjunction_on_an_earlier_optional_scan_drops_rows() -> Result<()> {
    check(&[
        (
            "OPTIONAL MATCH (n:C|Nope) RETURN n.x",
            &[&[int(1)], &[int(2)]],
        ),
        ("OPTIONAL MATCH (n:Nope|Nada) RETURN n.x", &[&[Value::Null]]),
        (
            "MATCH (m:X) OPTIONAL MATCH (n:X|Nope) RETURN m.x, n.x",
            &[&[int(5), int(5)]],
        ),
        // Its own WHERE null-extends, once however many labels have no node.
        (
            "OPTIONAL MATCH (n) WHERE n:Nope OR n:Nada RETURN count(*)",
            &[&[int(1)]],
        ),
        (
            "OPTIONAL MATCH (n) WHERE n:C OR n:Nope RETURN n.x",
            &[&[int(1)], &[int(2)]],
        ),
        (
            "OPTIONAL MATCH (n) MATCH (m:X) WHERE n:Nope OR n:Nada RETURN count(*)",
            &[&[int(0)]],
        ),
        (
            "OPTIONAL MATCH (n) MATCH (m:X) WHERE n:C OR n:Nope RETURN n.x",
            &[&[int(1)], &[int(2)]],
        ),
        (
            "MATCH (n) WITH n ORDER BY n.y DESC LIMIT 2 MATCH (m:X) WHERE n:C OR n:D RETURN n.y",
            &[&[int(9)]],
        ),
    ])
    .await
}

/// A `WHERE` filters the variable in scope, not an earlier one of its name.
#[tokio::test]
async fn where_filters_the_variable_in_scope() -> Result<()> {
    let one: &[Value] = &[int(1)];
    check(&[
        // Two rows of `c` are dropped by the WITH, but still multiply.
        ("MATCH (c:C), (a:X) WITH a MATCH (c:D) WHERE c.x = 1 RETURN c.x", &[one, one]),
        // Swapped names: `a` is now the D node.
        (
            "MATCH (a:C {x: 1}), (b:D) WITH a AS b, b AS a MATCH (m:X) WHERE a.x > 2 RETURN a.x, b.x",
            &[&[int(3), int(1)]],
        ),
        // A name that was a node is now a number.
        (
            "MATCH (c:C) WITH c.x AS c MATCH (m:X) WHERE c = 1 RETURN c",
            &[one],
        ),
        // The dropped name was a relationship's target.
        (
            "MATCH (a:C)-[:RA]->(b:D) WITH a MATCH (a)-[:RB]->(b) WHERE b.x = 2 RETURN b.x",
            &[&[int(2)]],
        ),
        // Label and type disjunctions follow the same rule.
        (
            "MATCH (n) WITH count(*) AS c MATCH (n) WHERE n:X OR n:Nope RETURN n.x",
            &[&[int(5)]],
        ),
        (
            "MATCH ()-[r:RA]->() WITH 1 AS one MATCH ()-[r]->() \
             WHERE type(r) = 'RB' OR type(r) = 'RC' RETURN type(r)",
            &[&[text("RB")], &[text("RC")]],
        ),
        // Two properties of the new variable are not a join with the old one.
        (
            "MATCH (c:C) WITH count(*) AS n MATCH (c:D) WHERE c.x = c.y RETURN c.x",
            &[one, &[int(2)]],
        ),
        (
            "MATCH (c:C), (a:X) WITH a MATCH (c:D) WHERE c.x = c.y AND c.x < a.x RETURN c.x",
            &[one, one, &[int(2)], &[int(2)]],
        ),
    ])
    .await
}

/// Declared endpoints narrow the scan of a relationship's source only when the
/// relationship is required and the source is the clause's own.
#[tokio::test]
async fn declared_endpoints_do_not_narrow_nodes_without_the_relationship() -> Result<()> {
    check(&[
        // RA runs from C to D; every other node keeps its row.
        (
            "MATCH (n) OPTIONAL MATCH (n)-[:RA]->(m) RETURN count(*), count(m)",
            &[&[int(6), int(1)]],
        ),
        (
            "MATCH (n:X) WITH n AS k MATCH (n) OPTIONAL MATCH (n)-[:RA]->(m) RETURN count(*)",
            &[&[int(6)]],
        ),
        // A zero-length match holds for a node of any label.
        ("MATCH (n)-[:RA*0..1]->(:X) RETURN n.x", &[&[int(5)]]),
        ("MATCH (n)-[:RA*0..1]->(m) RETURN count(*)", &[&[int(7)]]),
        // Its own scan may be narrowed, and still answers a NULL row.
        (
            "OPTIONAL MATCH (n)-[:RA]->(:X) RETURN n.x",
            &[&[Value::Null]],
        ),
        ("MATCH (n)-[:RA]->(m) RETURN n.x, m.x", &[&[int(1), int(1)]]),
    ])
    .await
}

/// `type(r)` is the type of the relationship in scope.
#[tokio::test]
async fn type_function_reads_the_variable_in_scope() -> Result<()> {
    let types: &[&[Value]] = &[&[text("RA")], &[text("RB")], &[text("RC")]];
    check(&[
        (
            "MATCH ()-[r:RA]->() WITH 1 AS one MATCH ()-[r]->() RETURN type(r)",
            types,
        ),
        (
            "MATCH ()-[r:RA]->() WITH count(r) AS n MATCH ()-[r]->() RETURN type(r)",
            types,
        ),
        (
            "MATCH ()-[r:RA]->() WITH r RETURN type(r)",
            &[&[text("RA")]],
        ),
    ])
    .await
}

/// A name given to several variables in turn reads each one's properties.
#[tokio::test]
async fn a_renamed_variable_keeps_its_properties() -> Result<()> {
    let want: &[&[Value]] = &[&[int(1), int(1)], &[int(2), int(2)], &[int(3), int(4)]];
    check(&[
        (
            "MATCH (a:C)-[]->(b) WITH a AS c, b WITH b AS c RETURN c.x, c.y",
            want,
        ),
        (
            "MATCH (a:C)-[]->(b) WITH a AS c, b WITH DISTINCT b AS c RETURN c.x, c.y",
            want,
        ),
        (
            "MATCH (a:C)-[]->(b) WITH a AS c, b AS d WITH d AS c, c AS d RETURN c.x, c.y",
            want,
        ),
    ])
    .await
}

/// A name used for a node in one place and a relationship in another.
#[tokio::test]
async fn one_name_for_a_node_and_a_relationship() -> Result<()> {
    check(&[
        (
            "MATCH (d:X)-[:RA*0..1]->(d) RETURN d.x AS k \
             UNION ALL OPTIONAL MATCH (a:C)-[d:RA]->(b) RETURN d.w AS k",
            &[&[int(1)], &[int(5)]],
        ),
        (
            "MATCH (a:C)-[r:RA]->(b) WITH a, b AS r MATCH (a)-[s]->() WHERE id(r) >= 0 RETURN s.w",
            &[&[int(1)], &[int(2)]],
        ),
        (
            "MATCH (a)-[b:RA]->() MATCH (a)-[b]->() WITH a MATCH (b)-[s:RA]->()<-[*0..1]-(:D) \
             RETURN b.x, s.w",
            &[&[int(1), int(1)]],
        ),
    ])
    .await
}

/// `ORDER BY` after a projection reads the names the projection gives.
#[tokio::test]
async fn order_by_reads_the_projected_names() -> Result<()> {
    const P: &str = "MATCH (a:C)-[]->(b:D)";
    // The target with the largest x is D3, from C2; the largest source x is 2.
    let mut cases = Vec::new();
    for (projection, last) in [
        (
            "WITH b AS a, a.y AS s ORDER BY a.x LIMIT 1",
            "RETURN a.x, s",
        ),
        (
            "WITH DISTINCT b AS a, a.y AS s ORDER BY a.x LIMIT 1",
            "RETURN a.x, s",
        ),
        (
            "WITH b AS a, a.y AS s, count(*) AS n ORDER BY a.x LIMIT 1",
            "RETURN a.x, s",
        ),
        (
            "WITH b AS a, a AS b ORDER BY a.x LIMIT 1",
            "RETURN a.x, b.y",
        ),
        (
            "WITH DISTINCT b AS a, a AS b ORDER BY a.x LIMIT 1",
            "RETURN a.x, b.y",
        ),
        ("WITH b.x AS a, a.y AS b ORDER BY a LIMIT 1", "RETURN a, b"),
    ] {
        cases.push((format!("{P} {projection} {last}"), [int(1), int(1)]));
        let descending = projection.replace(" LIMIT", " DESC LIMIT");
        cases.push((format!("{P} {descending} {last}"), [int(3), int(9)]));
    }
    // Sources and targets sorting alike would hide a wrong key.
    let opposed = "MATCH (a:C {x: 1})-[]->(b:D) WITH b AS a, -b.x AS k, b.x AS bx \
                   WITH a AS b, k AS a, bx ORDER BY a LIMIT 1 RETURN b.x, bx";
    cases.push((opposed.to_string(), [int(2), int(2)]));
    for (query, want) in &cases {
        check(&[(query, &[want])]).await?;
    }
    // `a.x` is projected as `s`, but `a` is `b` once projected.
    check(&[
        (
            "MATCH (a:C)-[]->(b:D) WITH b AS a, a.x AS s ORDER BY a.x, s LIMIT 2 RETURN a.x, s",
            &[&[int(1), int(1)], &[int(2), int(1)]],
        ),
        (
            "MATCH (a:C), (b:D) WITH b AS a, a.x AS s ORDER BY a.x DESC, s LIMIT 1 RETURN a.x, s",
            &[&[int(3), int(1)]],
        ),
        (
            "MATCH (a:C), (b:D) WITH b AS a, a.x AS s ORDER BY a.x, s DESC LIMIT 1 RETURN a.x, s",
            &[&[int(1), int(2)]],
        ),
    ])
    .await
}

/// A mandatory `MATCH` of a bound variable drops the rows where it is NULL.
#[tokio::test]
async fn matching_a_null_node_again_drops_the_row() -> Result<()> {
    check(&[
        (
            "OPTIONAL MATCH (n:Nope) MATCH (n) RETURN count(*)",
            &[&[int(0)]],
        ),
        (
            "OPTIONAL MATCH (n:C {x: 1}) MATCH (n) RETURN n.x",
            &[&[int(1)]],
        ),
        (
            "OPTIONAL MATCH (n:Nope) MATCH (n), (m:X) RETURN count(*)",
            &[&[int(0)]],
        ),
        (
            "OPTIONAL MATCH (n:Nope) OPTIONAL MATCH (n) RETURN count(*)",
            &[&[int(1)]],
        ),
    ])
    .await
}

/// `DISTINCT` holds one relationship once, however it was walked.
#[tokio::test]
async fn distinct_relationships_ignore_the_walked_direction() -> Result<()> {
    let one: &[&[Value]] = &[&[int(1)]];
    check(&[
        ("MATCH ()-[r:RA]-() WITH DISTINCT r RETURN r.w", one),
        ("MATCH ()-[r:RA]-() WITH DISTINCT r AS s RETURN s.w", one),
        (
            "MATCH ()-[r:RA]-() WITH DISTINCT r RETURN startNode(r).x",
            one,
        ),
        ("MATCH ()-[r:RA]-() WITH DISTINCT r RETURN count(r)", one),
        (
            "MATCH ()-[r:RA]-() WITH r, count(*) AS n RETURN r.w, n",
            &[&[int(1), int(2)]],
        ),
        (
            "MATCH ()-[r:RA]-() RETURN id(r) = id(r), count(*)",
            &[&[Value::Bool(true), int(2)]],
        ),
    ])
    .await
}

/// A relationship bound to NULL matches nothing, and an `OPTIONAL MATCH` of it
/// keeps the row.
#[tokio::test]
async fn an_optional_match_of_a_null_relationship_keeps_the_row() -> Result<()> {
    let kept: &[&[Value]] = &[&[int(5), Value::Null]];
    check(&[
        ("OPTIONAL MATCH ()-[r:Nope]->() MATCH (n:X) OPTIONAL MATCH (n)-[r]->() RETURN n.x, r.w", kept),
        ("OPTIONAL MATCH ()-[r:Nope]->() MATCH (n:X) OPTIONAL MATCH (n)-[r]->(m) RETURN n.x, m.x", kept),
        ("OPTIONAL MATCH ()-[r:Nope]->() MATCH (n:X) OPTIONAL MATCH ()-[r]->() RETURN n.x, r.w", kept),
        ("OPTIONAL MATCH ()-[r:Nope]->() MATCH (n:C) MATCH (n)-[r]->() RETURN n.x, r.w", &[]),
    ])
    .await
}

/// A failed `OPTIONAL MATCH` back to a bound node leaves that node bound.
#[tokio::test]
async fn an_optional_match_back_to_a_bound_node_keeps_it() -> Result<()> {
    let bound: &[&[Value]] = &[&[int(1), int(1)]];
    check(&[
        (
            "MATCH (n:C)-[:RA]->(m) OPTIONAL MATCH (m)-[]->(n) RETURN n.x, m.x",
            bound,
        ),
        (
            "MATCH (n:C)-[:RA*1..2]->(m) OPTIONAL MATCH (m)-[]->(n) RETURN n.x, m.x",
            bound,
        ),
        (
            "MATCH (n:C)-[:RA|Nope*1..2]->(m) OPTIONAL MATCH (m)-[]->(n) RETURN n.x, m.x",
            bound,
        ),
        (
            "MATCH (n:C)-[:RA|Nope*1..2]->(m) OPTIONAL MATCH (n)-[:RB]->(m) RETURN n.x, m.x",
            bound,
        ),
    ])
    .await
}

/// An `OPTIONAL MATCH` whose names are all bound changes no row, and one that
/// matches a bound relationship again keeps its other steps off it.
#[tokio::test]
async fn an_optional_match_of_bound_names() -> Result<()> {
    check(&[
        (
            "MATCH (a)-[r]->(b) OPTIONAL MATCH (b)-[r]->(a) RETURN count(*)",
            &[&[int(3)]],
        ),
        (
            "MATCH (a)-[r]->(b) OPTIONAL MATCH (b)-[r]->(a), (:X) RETURN count(*)",
            &[&[int(3)]],
        ),
        (
            "MATCH (a)-[r]->(b) OPTIONAL MATCH (b)-[r]->(a), (c:X) RETURN count(c)",
            &[&[int(0)]],
        ),
        (
            "MATCH (a)-[r]->(b) OPTIONAL MATCH (a)-[r]->(b), (c:X) RETURN count(c)",
            &[&[int(3)]],
        ),
        (
            "OPTIONAL MATCH (n:Nope) OPTIONAL MATCH (n), (c:X) RETURN c.x",
            &[&[Value::Null]],
        ),
        // C1 has two relationships, C2 one.
        (
            "MATCH (a:C)-[r]->() OPTIONAL MATCH (a)-[r]->(), (a)-[s]->() RETURN r.w, s.w",
            &[&[int(1), int(2)], &[int(2), int(1)], &[int(3), Value::Null]],
        ),
        (
            "MATCH (a:C)-[r]->() MATCH (a)-[r]->(), (a)-[s]->() RETURN r.w, s.w",
            &[&[int(1), int(2)], &[int(2), int(1)]],
        ),
    ])
    .await
}

/// A step that fails is seen although an earlier step has columns of its names.
#[tokio::test]
async fn an_optional_step_that_fails_is_not_masked_by_an_earlier_one() -> Result<()> {
    check(&[(
        "MATCH (a:C {x: 1})-[*0..1]->(b) OPTIONAL MATCH (n:C)-[*1..1]->(m:D), (c:X)-[*1..1]->(m) \
         WHERE a.x = 1 RETURN b.x, n.x, c.x",
        &[
            &[int(1), Value::Null, Value::Null],
            &[int(1), Value::Null, Value::Null],
            &[int(2), Value::Null, Value::Null],
        ],
    )])
    .await
}

/// Labels on a node the clause has already bound constrain the optional
/// pattern: a row they reject is null-extended.
#[tokio::test]
async fn labels_on_a_repeated_optional_node_null_extend() -> Result<()> {
    check(&[
        (
            "OPTIONAL MATCH (n:C)-[:RA]->(), (n:D) RETURN n.x",
            &[&[Value::Null]],
        ),
        (
            "OPTIONAL MATCH (n:C), (n:D)-[]->(m) RETURN n.x, m.x",
            &[&[Value::Null, Value::Null]],
        ),
        ("OPTIONAL MATCH (n:C), (n {x: 2}) RETURN n.x", &[&[int(2)]]),
        ("MATCH (n:C), (n:D) RETURN n.x", &[]),
    ])
    .await
}

/// Every row entering an `OPTIONAL MATCH` leaves it, duplicates included, also
/// when the clause starts from a node it scans for itself.
#[tokio::test]
async fn optional_match_keeps_duplicate_entering_rows() -> Result<()> {
    let nulls: &[&[Value]] = &[
        &[int(1), Value::Null],
        &[int(1), Value::Null],
        &[int(2), Value::Null],
    ];
    check(&[
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C) WHERE n.x > u + 7 RETURN u, n.x",
            nulls,
        ),
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C)-[]->(m) WHERE m.x > 7 RETURN u, n.x",
            nulls,
        ),
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C), (m:D) WHERE m.x > 7 RETURN u, n.x",
            nulls,
        ),
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C)-[*1..2]->(m:X) RETURN u, n.x",
            nulls,
        ),
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C)-[:RA|Nope*1..2]->(m:X) RETURN u, n.x",
            nulls,
        ),
        // The second hop does not start where the first did not end.
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C)-[:RA*1..2]->(n)-[]->(m) RETURN u, n.x",
            nulls,
        ),
        (
            "UNWIND [1, 1, 2] AS u OPTIONAL MATCH (n:C)-[]->(), (m:X) WHERE m.x < u RETURN u, n.x",
            nulls,
        ),
    ])
    .await
}

/// Also when an earlier clause walked back to the same node.
#[tokio::test]
async fn optional_match_keeps_duplicates_after_an_earlier_cycle() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (a:N {k: 1})-[:L]->(a), (a)-[:L]->(a), (:M)-[:L]->(:M)")
        .await?;
    tx.commit().await?;
    let query =
        "MATCH (a:N)-[]->(a) OPTIONAL MATCH (b:M)-[]->(c:M), (d)-[]->(a:Nope) RETURN a.k, b";
    assert_eq!(
        sorted_rows(&db, query).await?,
        [[int(1), Value::Null], [int(1), Value::Null]]
    );
    Ok(())
}

/// A relationship is walked once per match, also back to a node already bound.
#[tokio::test]
async fn relationships_to_a_bound_node_are_not_reused() -> Result<()> {
    for declared in [true, false] {
        let db = Uni::in_memory().build().await?;
        if declared {
            db.schema()
                .label("N")
                .property("k", DataType::Int64)
                .edge_type("L", &["N"], &["N"])
                .apply()
                .await?;
        }
        let tx = db.session().tx().await?;
        tx.execute("CREATE (a:N {k: 1})-[:L]->(a), (a)-[:L]->(:N {k: 2})")
            .await?;
        tx.commit().await?;
        let two: &[&[Value]] = &[&[int(1), int(2)]];
        for query in [
            "MATCH (n)-[]->(n)-[]-(m) RETURN n.k, m.k",
            "MATCH (n)-[:L]->(n)-[:L]-(m) RETURN n.k, m.k",
            "MATCH (n:N) MATCH (n)-[]->(n)-[]-(m) RETURN n.k, m.k",
            "MATCH (n:N) MATCH ()-[]->(n)-[]->(m) RETURN n.k, m.k",
            "MATCH (n)-[]->(n), (n)-[]->(m) RETURN n.k, m.k",
            "OPTIONAL MATCH (n)-[]->(n)-[]-(m) RETURN n.k, m.k",
        ] {
            assert_eq!(
                sorted_rows(&db, query).await?,
                two,
                "declared {declared}: {query}"
            );
        }
        // N2 has no loop, so the second hop does not start.
        let query = "MATCH (n:N) OPTIONAL MATCH (n)-[]->(n)-[]-(m) RETURN n.k, m.k";
        assert_eq!(
            sorted_rows(&db, query).await?,
            [[int(1), int(2)], [int(2), Value::Null]],
            "declared {declared}"
        );
    }
    Ok(())
}

/// Relationship uniqueness holds within a clause, not across clauses.
#[tokio::test]
async fn a_later_clause_may_walk_the_same_relationship() -> Result<()> {
    for declared in [true, false] {
        let db = Uni::in_memory().build().await?;
        if declared {
            db.schema()
                .label("N")
                .property("k", DataType::Int64)
                .edge_type("L", &["N"], &["N"])
                .apply()
                .await?;
        }
        let tx = db.session().tx().await?;
        tx.execute("CREATE (a:N {k: 1})-[:L]->(a), (:N {k: 2})-[:L]->(a)")
            .await?;
        tx.commit().await?;
        for (query, want) in [
            // Matched again, a bound relationship is one relationship.
            ("MATCH ()-[r]->() MATCH ()-[r]->() RETURN count(*)", 2),
            (
                "MATCH ()-[r]->() MATCH ()-[r]->() MATCH ()-[r]->() RETURN count(*)",
                2,
            ),
            (
                "MATCH ()-[r:L|Nope]->() MATCH ()-[r]->() MATCH ()-[r]->() RETURN count(*)",
                2,
            ),
            (
                "MATCH ()-[r]->() OPTIONAL MATCH (:Nope)-[r]->() MATCH ()-[r]->() RETURN count(*)",
                2,
            ),
            ("MATCH (a)-[]->(d) MATCH (d)-[]->(d) RETURN count(*)", 2),
            (
                "MATCH (a)-[]->(d) MATCH (d)-[:L|Nope]->(d) RETURN count(*)",
                2,
            ),
            ("MATCH (a)-[]->(d) MATCH (b)-[]->(d) RETURN count(*)", 4),
            (
                "MATCH (a)-[]->(d) MATCH (b)-[:L|Nope]->(d) RETURN count(*)",
                4,
            ),
            (
                "MATCH (d) MATCH (a)-[]->(d) MATCH (b)-[]->(d) RETURN count(*)",
                4,
            ),
            (
                "MATCH (d) MATCH (a)-[]->(d), (b)-[]->(d) RETURN count(*)",
                2,
            ),
        ] {
            assert_eq!(
                sorted_rows(&db, query).await?,
                [[int(want)]],
                "declared {declared}: {query}"
            );
        }
    }
    Ok(())
}

/// An aliased result column of a procedure called inside a query.
#[tokio::test]
async fn an_aliased_yield_keeps_its_value() -> Result<()> {
    check_on(
        &[true],
        &[
            (
                "MATCH (n:X) CALL uni.schema.labels() YIELD label AS l RETURN n.x, l",
                &[
                    &[int(5), text("C")],
                    &[int(5), text("D")],
                    &[int(5), text("X")],
                ],
            ),
            (
                "MATCH (n:X) CALL uni.schema.labels() YIELD label AS l WHERE l = 'C' RETURN l",
                &[&[text("C")]],
            ),
        ],
    )
    .await
}

/// A name the body does not import is its own, also in a pushed predicate.
#[tokio::test]
async fn a_subquery_predicate_reads_its_own_variable() -> Result<()> {
    check(&[
        (
            "MATCH (c:X), (d:C) CALL { WITH c MATCH (d:D) WHERE d.x = 3 RETURN count(*) AS n } \
             RETURN d.x, n",
            &[&[int(1), int(1)], &[int(2), int(1)]],
        ),
        (
            "MATCH (c:X), (d:C) CALL { WITH c MATCH ()-[d:RA]->(e) WHERE d.w = 1 RETURN e.x AS n } \
             RETURN d.x, n",
            &[&[int(1), int(1)], &[int(2), int(1)]],
        ),
        // Its identity too, not only its properties.
        (
            "MATCH (c:X), (d:C) CALL { WITH c MATCH (d)-[*0..1]->(d) RETURN count(*) AS n } \
             RETURN d.x, n",
            &[&[int(1), int(6)], &[int(2), int(6)]],
        ),
        // Imported, it is the enclosing row's.
        (
            "MATCH (d:C) CALL { WITH d MATCH (e:D) WHERE e.x = d.x RETURN e.y AS n } RETURN d.x, n",
            &[&[int(1), int(1)], &[int(2), int(2)]],
        ),
    ])
    .await
}

/// A `UNION` body returns its columns and its rows.
#[tokio::test]
async fn a_union_subquery_returns_its_rows() -> Result<()> {
    check(&[
        (
            "MATCH (c:X) CALL { MATCH (c:C)<-[r:RA]-(c), (c:D) RETURN r.w AS v \
             UNION MATCH (a), (b) WHERE c.x = 5 RETURN c.y AS v } RETURN c.x, v",
            &[&[int(5), int(5)]],
        ),
        (
            "MATCH (n:C) CALL { MATCH (d:D) RETURN d.x AS v UNION ALL MATCH (d:X) RETURN d.x AS v } \
             RETURN count(*), sum(v)",
            &[&[int(8), int(22)]],
        ),
        (
            "MATCH (n:C) CALL { WITH n RETURN n.x AS v UNION RETURN 'a' AS v } \
             RETURN n.x, v",
            &[
                &[int(1), int(1)],
                &[int(1), text("a")],
                &[int(2), int(2)],
                &[int(2), text("a")],
            ],
        ),
        ("CALL { RETURN 1 AS v UNION ALL RETURN 2 AS v } RETURN v", &[&[int(1)], &[int(2)]]),
    ])
    .await
}

/// A list value reaches a scan only for the variable the `UNWIND` still binds.
#[tokio::test]
async fn unwind_values_follow_the_variable_in_scope() -> Result<()> {
    check(&[
        ("UNWIND [1, 2] AS x WITH x + 1 AS x MATCH (d:D) WHERE d.x = x RETURN d.x", &[&[int(2)], &[int(3)]]),
        (
            "UNWIND [1, 2] AS x WITH count(x) AS x MATCH (d:D) WHERE d.x = x RETURN d.x",
            &[&[int(2)]],
        ),
        (
            "UNWIND [1, 2] AS x UNWIND [3] AS y WITH y AS x, x AS y MATCH (d:D) WHERE d.x = x RETURN d.x, y",
            &[&[int(3), int(1)], &[int(3), int(2)]],
        ),
        (
            "UNWIND [{k: 1}] AS m WITH {k: 3} AS m MATCH (d:D) WHERE d.x = m.k RETURN d.x",
            &[&[int(3)]],
        ),
    ])
    .await
}

/// A filter moved below a procedure call or subquery keeps its variable.
#[tokio::test]
async fn where_after_a_call_filters_the_variable_in_scope() -> Result<()> {
    // `uni.schema.labels()` lists declared labels.
    check_on(
        &[true],
        &[
            (
                "MATCH (label:C) WITH count(*) AS n CALL uni.schema.labels() YIELD label \
             WHERE label = 'C' RETURN label",
                &[&[text("C")]],
            ),
            (
                "OPTIONAL MATCH (n:C) CALL uni.schema.labels() YIELD label \
             WHERE n.x > 1000 RETURN label",
                &[],
            ),
            (
                "MATCH (a)-[r]->(b) CALL uni.schema.labels() YIELD label MATCH (x:X) \
             WHERE (type(r) = 'RA' OR type(r) = 'RB') AND label = 'C' RETURN type(r)",
                &[&[text("RA")], &[text("RB")]],
            ),
            // Shapes the operator's own evaluator could not run.
            (
                "MATCH (n:C) CALL uni.schema.labels() YIELD label \
             WHERE n.x IN [2, 3] AND label = 'C' RETURN n.x, label",
                &[&[int(2), text("C")]],
            ),
        ],
    )
    .await?;
    // Only what the subquery returns leaves it.
    check(&[(
        "CALL { MATCH (z:C) RETURN count(z) AS q } MATCH (z:D) WHERE z.x = q RETURN z.x",
        &[&[int(2)]],
    )])
    .await
}

/// `~=` replaces a scan only where the scan is the variable's and mandatory.
#[tokio::test]
async fn knn_predicate_does_not_reach_an_earlier_optional_or_dropped_scan() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for label in ["V", "W"] {
        db.schema()
            .label(label)
            .property("id", DataType::Int64)
            .property_nullable("e", DataType::Vector { dimensions: 2 })
            .index(
                "e",
                IndexType::Vector(VectorIndexCfg {
                    algorithm: VectorAlgo::Flat,
                    metric: VectorMetric::Cosine,
                    embedding: None,
                }),
            )
            .apply()
            .await?;
    }
    db.schema().label("X").apply().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:X), (:W {id: 7, e: [1.0, 0.0]})")
        .await?;
    tx.commit().await?;

    // V is empty. The WHERE drops the NULL row, or the query is refused: `~=`
    // has no per-row meaning.
    let query = "OPTIONAL MATCH (n:V) MATCH (m:X) WHERE n.e ~= [1.0, 0.0] RETURN n.id";
    match db.session().query(query).await {
        Ok(r) => assert_eq!(r.len(), 0, "{:?}", r.rows()),
        Err(e) => assert!(e.to_string().contains("top-K vector index scan"), "{e}"),
    }
    // The dropped `n` was a V; the one in scope is a W.
    let query = "MATCH (x:X) OPTIONAL MATCH (n:V) WITH x MATCH (n:W) \
                 WHERE n.e ~= [1.0, 0.0] RETURN n.id";
    assert_eq!(sorted_rows(&db, query).await?, [[int(7)]]);
    Ok(())
}

/// An expression index answers for its own label, not for a later variable
/// that took the name of one of that label's nodes.
#[tokio::test]
async fn expression_index_rewrite_follows_the_variable_in_scope() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING)").await?;
    tx.execute("CREATE LABEL Bot (email STRING)").await?;
    tx.execute("CREATE INDEX lower_email FOR (u:User) ON (lower(u.email))")
        .await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:User {email: 'A@x'}), (:Bot {email: 'B@x'})")
        .await?;
    tx.commit().await?;
    let query = "MATCH (u:User) WITH count(*) AS n MATCH (u:Bot) \
                 WHERE lower(u.email) = 'b@x' RETURN u.email";
    assert_eq!(sorted_rows(&db, query).await?, [[text("B@x")]]);
    Ok(())
}
