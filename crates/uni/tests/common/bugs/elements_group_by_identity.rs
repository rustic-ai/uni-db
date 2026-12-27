// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A node or a relationship is itself, whatever was read of it: rows that hold
//! it with other properties, or from before and after an update, are one group.
//! A path is its nodes and relationships in order.
//!
//! openCypher compares elements by identity. Rows of a node were grouped by the
//! node's columns, its properties among them.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

async fn column(db: &Uni, query: &str) -> Result<Vec<Value>> {
    let result = db.session().query(query).await?;
    Ok(result
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect())
}

async fn run(db: &Uni, statement: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// `(1)-[:R]->(2)` and `(1)-[:R]->(3)`, where 2 and 3 have the same `v`: of a
/// declared label and type, or not.
async fn graph(declared: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declared {
        db.schema()
            .label("P")
            .property("id", DataType::Int64)
            .property_nullable("v", DataType::Int64)
            .done()
            .edge_type("R", &["P"], &["P"])
            .property_nullable("w", DataType::Int64)
            .done()
            .apply()
            .await?;
    }
    run(
        &db,
        "CREATE (a:P {id: 1, v: 0}), (b:P {id: 2, v: 1}), (c:P {id: 3, v: 1}), \
         (a)-[:R {w: 1}]->(b), (a)-[:R {w: 1}]->(c)",
    )
    .await?;
    Ok(db)
}

/// Every way to hold an element `x`.
const HOLDERS: [&str; 4] = ["x", "[x]", "{k: x}", "[{k: [x]}]"];

/// Checks that the column `x` of `rows` has `want` groups, also inside lists and
/// maps.
async fn groups(db: &Uni, rows: &str, want: i64) -> Result<()> {
    for holder in HOLDERS {
        for tail in [
            "WITH DISTINCT h RETURN count(*)",
            "WITH h, count(*) AS c RETURN count(*)",
            "RETURN count(DISTINCT h)",
            "RETURN size(collect(DISTINCT h))",
        ] {
            let query = format!("{rows} WITH {holder} AS h {tail}");
            assert_eq!(column(db, &query).await?, [Value::Int(want)], "{query}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn elements_are_as_many_as_their_ids() -> Result<()> {
    for declared in [true, false] {
        let db = graph(declared).await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for (rows, want) in [
                // Both ends of each relationship: 1 is met twice.
                ("MATCH (x:P)-[:R]-()", 3),
                ("MATCH ()-[x:R]-()", 2),
                // Two nodes with the same properties are two.
                ("MATCH (x:P {v: 1})", 2),
                // A path and its reverse are two.
                ("MATCH x = (:P)-[:R]-(:P)", 4),
                ("UNWIND [1, 2] AS i MATCH x = (:P)-[:R]->(:P)", 2),
                (
                    "UNWIND [1, 2] AS i MATCH x = (:P {id: 1})-[:R*1..2]-(:P)",
                    2,
                ),
                // What a list returns is what was matched.
                (
                    "MATCH (n:P) WITH collect(n) AS ns MATCH (m:P) UNWIND ns + [m] AS x",
                    3,
                ),
            ] {
                groups(&db, rows, want).await?;
            }
        }
    }
    Ok(())
}

/// The branches of a `UNION` read an element with different properties.
#[tokio::test]
async fn a_union_returns_an_element_once() -> Result<()> {
    for declared in [true, false] {
        let db = graph(declared).await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for (left, right, want) in [
                ("MATCH (x:P)", "MATCH (x:P) WHERE x.v >= 0", 3),
                ("MATCH (x:P)", "MATCH (x)-[:R]-()", 3),
                ("MATCH (x:P)", "MATCH (:P)-[:R]->(x)", 3),
                (
                    "MATCH (n:P) WITH collect(n) AS ns UNWIND ns AS x",
                    "MATCH (x:P)",
                    3,
                ),
                ("MATCH ()-[x:R]->()", "MATCH ()-[x:R {w: 1}]-()", 2),
                (
                    "MATCH x = (:P)-[:R]->()",
                    "MATCH x = (a:P)-[:R]->(b) WHERE b.v = 1",
                    2,
                ),
            ] {
                for holder in HOLDERS {
                    let query =
                        format!("{left} RETURN {holder} AS h UNION {right} RETURN {holder} AS h");
                    assert_eq!(column(&db, &query).await?.len(), want, "{query}");
                }
            }
        }
    }
    Ok(())
}

/// Rows that hold an element as it was and as it is after an update.
#[tokio::test]
async fn an_updated_element_is_still_itself() -> Result<()> {
    for declared in [true, false] {
        for flushed in [false, true] {
            let db = graph(declared).await?;
            if flushed {
                db.flush().await?;
            }
            for (rows, want) in [
                ("UNWIND [5, 6] AS i MATCH (x:P {id: 1}) SET x.v = i", 1),
                ("UNWIND [5, 6] AS i MATCH (:P)-[x:R]->(:P) SET x.w = i", 2),
                (
                    "UNWIND [5, 6] AS i MATCH x = (n:P {id: 1})-[:R]->() SET n.v = i",
                    2,
                ),
                (
                    "MATCH (n:P {id: 1}) WITH n, collect(n) AS old SET n.v = 9 \
                     WITH n, old UNWIND old + [n] AS x",
                    1,
                ),
            ] {
                for holder in HOLDERS {
                    for tail in [
                        "WITH DISTINCT h RETURN count(*)",
                        "WITH h, count(*) AS c RETURN count(*)",
                        "RETURN count(DISTINCT h)",
                    ] {
                        let query = format!("{rows} WITH {holder} AS h {tail}");
                        let tx = db.session().tx().await?;
                        let result = tx.query(&query).await?;
                        assert_eq!(result.rows()[0].values()[0], Value::Int(want), "{query}");
                        tx.rollback();
                    }
                }
            }
        }
    }
    Ok(())
}

/// Grouping by an element alone keeps its properties for the clauses after it,
/// and what the statement returns beside it still counts.
#[tokio::test]
async fn a_grouped_element_keeps_its_properties() -> Result<()> {
    let int = |i: i64| Value::Int(i);
    for declared in [true, false] {
        let db = graph(declared).await?;
        for (query, want) in [
            (
                "MATCH (n:P)-[:R]-() WITH n, count(*) AS c RETURN n.id * 100 + n.v * 10 + c AS v \
                 ORDER BY v",
                vec![int(102), int(211), int(311)],
            ),
            (
                "MATCH (n:P)-[:R]-() WITH DISTINCT n RETURN n.id * 10 + n.v AS v ORDER BY v",
                vec![int(10), int(21), int(31)],
            ),
            (
                "MATCH (a:P)-[:R]->(b) WITH DISTINCT a, b.id AS v RETURN v ORDER BY v",
                vec![int(2), int(3)],
            ),
            // A column may be named like a property of the node beside it.
            (
                "MATCH (a:P)-[:R]->(b) WITH DISTINCT a, b.id AS `a.w` RETURN count(*)",
                vec![int(2)],
            ),
            // A node that was not found is null, and one group.
            (
                "UNWIND [1, 2] AS i OPTIONAL MATCH (n:P {id: 9}) WITH DISTINCT n \
                 RETURN n IS NULL AS v",
                vec![Value::Bool(true)],
            ),
            (
                "UNWIND [1, 2] AS i OPTIONAL MATCH (n:P {id: 9}) RETURN count(DISTINCT [n][0])",
                vec![int(0)],
            ),
        ] {
            assert_eq!(column(&db, query).await?, want, "{query}");
        }
    }
    Ok(())
}
