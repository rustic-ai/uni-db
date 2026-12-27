// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A null is one group, wherever it comes from: a property that was never set,
//! one that was removed, a literal, an element of a list.
//!
//! In a column of values of any type a null can be a null cell or the encoding
//! of null. Grouping compared the two by their bytes, which made two groups.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

/// Makes the row executor run the whole statement.
const ROW_PLAN: &str = "CALL uni.admin.compactionStatus() YIELD l1_runs ";

/// Nulls from every kind of expression beside `1`.
const COMPUTED: &str =
    "UNWIND [1, null, [null][0], head([]), CASE WHEN false THEN 1 END, 1.0] AS v";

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

/// One row with `1` and three with a null, of `label`: never set, set to null
/// and removed.
async fn create(db: &Uni, label: &str) -> Result<()> {
    for create in [
        format!("CREATE (:{label} {{id: 1, p: 1}}), (:{label} {{id: 2}})"),
        format!("CREATE (:{label} {{id: 3, p: null}}), (:{label} {{id: 4, p: 7}})"),
        format!("MATCH (n:{label} {{id: 4}}) SET n.p = null"),
    ] {
        run(db, &create).await?;
    }
    Ok(())
}

/// Checks that `rows`, which gives a column `v` of one `1` and nulls, has two
/// groups in every operation that makes groups.
async fn two_groups(db: &Uni, rows: &str, nulls: i64) -> Result<()> {
    let int = Value::Int;
    for prefix in ["", ROW_PLAN] {
        for (tail, want) in [
            ("WITH DISTINCT v RETURN count(*)", int(2)),
            ("WITH v, count(*) AS c RETURN count(*)", int(2)),
            ("RETURN count(DISTINCT v)", int(1)),
            (
                "WITH v, count(*) AS c WITH v, c WHERE v IS NULL RETURN c",
                int(nulls),
            ),
        ] {
            let query = format!("{prefix}{rows} {tail}");
            assert_eq!(column(db, &query).await?, [want], "{query}");
        }
        // The nulls are peers, after every value.
        let query = format!(
            "{prefix}{rows} WITH rank() OVER (ORDER BY v) AS r, v WHERE v IS NULL RETURN DISTINCT r"
        );
        assert_eq!(column(db, &query).await?.len(), 1, "{query}");
    }
    let query = format!(
        "{rows} WITH count(*) OVER (PARTITION BY v) AS c, v WHERE v IS NULL RETURN DISTINCT c"
    );
    assert_eq!(column(db, &query).await?, [int(nulls)], "{query}");
    for union in [
        format!("{rows} RETURN v UNION RETURN null AS v"),
        format!("RETURN null AS v UNION {rows} RETURN v"),
        format!("{rows} RETURN v UNION UNWIND ['a', null] AS v RETURN v"),
    ] {
        let got = column(db, &union).await?;
        let found = got.iter().filter(|v| v.is_null()).count();
        assert_eq!(found, 1, "{union}: {got:?}");
    }
    Ok(())
}

#[tokio::test]
async fn stored_nulls_are_one_group() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Typed")
        .property("id", DataType::Int64)
        .property_nullable("p", DataType::Int64)
        .done()
        .label("Dynamic")
        .property("id", DataType::Int64)
        .property_nullable("p", DataType::CypherValue)
        .done()
        .apply()
        .await?;
    let labels = ["Typed", "Dynamic", "Undeclared"];
    for label in labels {
        create(&db, label).await?;
    }
    // In the buffer, on disk, and half of each.
    for (state, copies) in [("buffered", 1), ("flushed", 1), ("both", 2)] {
        match state {
            "flushed" => db.flush().await?,
            "both" => {
                for label in labels {
                    create(&db, label).await?;
                }
            }
            _ => {}
        }
        for label in labels {
            let rows = format!("MATCH (n:{label}) WITH n.p AS v");
            two_groups(&db, &rows, 3 * copies).await?;
            // A null joins nothing.
            let join = format!("MATCH (a:{label}), (b:{label}) WHERE a.p = b.p RETURN count(*)");
            assert_eq!(
                column(&db, &join).await?,
                [Value::Int(copies * copies)],
                "{state}: {join}"
            );
        }
        for (left, right) in [("Typed", "Dynamic"), ("Undeclared", "Dynamic")] {
            let join = format!("MATCH (a:{left}), (b:{right}) WHERE a.p = b.p RETURN count(*)");
            assert_eq!(
                column(&db, &join).await?,
                [Value::Int(copies * copies)],
                "{state}: {join}"
            );
            let union =
                format!("MATCH (n:{left}) RETURN n.p AS v UNION MATCH (n:{right}) RETURN n.p AS v");
            assert_eq!(column(&db, &union).await?.len(), 2, "{state}: {union}");
        }
        // Stored nulls beside computed ones.
        let mixed = "MATCH (n:Undeclared) UNWIND [n.p, null, [null][0]] AS v \
                     WITH DISTINCT v RETURN count(*)";
        assert_eq!(column(&db, mixed).await?, [Value::Int(2)], "{state}");
    }
    Ok(())
}

#[tokio::test]
async fn computed_nulls_are_one_group() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    two_groups(&db, &format!("{COMPUTED} WITH v"), 4).await
}
