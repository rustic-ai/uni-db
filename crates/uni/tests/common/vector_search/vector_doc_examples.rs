// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The vector guide's worked examples, run as written (`website/docs/guides/
//! vector-search.md`, "Recommendation System" and "Duplicate Detection"):
//! subscripting a stored vector (`e[i]`) and a `uni.vector.query` whose query
//! vector comes from each input row.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Session, Uni, Value};

const DIM: usize = 4;

/// Products with distinct embeddings, a user who viewed `p1` and `p2`.
async fn catalog(flush: bool) -> Result<(Uni, Session)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Product")
        .property("name", DataType::String)
        .property("desc_embedding", DataType::Vector { dimensions: DIM })
        .done()
        .label("User")
        .property("id", DataType::Int64)
        .done()
        .edge_type("VIEWED", &["User"], &["Product"])
        .done()
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    for (name, emb) in [
        ("p1", "[1.0, 0.0, 0.0, 0.0]"),
        ("p2", "[0.0, 1.0, 0.0, 0.0]"),
        ("p3", "[0.6, 0.4, 0.0, 0.0]"),
        ("p4", "[0.0, 0.0, 1.0, 0.0]"),
    ] {
        tx.execute(&format!(
            "CREATE (:Product {{name: '{name}', desc_embedding: {emb}}})"
        ))
        .await?;
    }
    tx.execute(
        "MATCH (a:Product {name: 'p1'}), (b:Product {name: 'p2'}) \
         CREATE (u:User {id: 1}), (u)-[:VIEWED]->(a), (u)-[:VIEWED]->(b)",
    )
    .await?;
    tx.commit().await?;
    if flush {
        db.flush().await?;
    }
    Ok((db, session))
}

fn floats(value: &Value) -> Vec<f64> {
    match value {
        Value::List(items) => items
            .iter()
            .map(|v| match v {
                Value::Float(f) => *f,
                Value::Int(i) => *i as f64,
                other => panic!("non-numeric element {other:?}"),
            })
            .collect(),
        Value::Vector(v) => v.iter().map(|f| f64::from(*f)).collect(),
        other => panic!("expected a list, got {other:?}"),
    }
}

/// `e[i]` reads element `i` of a stored vector, in L0 and after a flush.
#[tokio::test]
async fn a_stored_vector_can_be_subscripted() -> Result<()> {
    for flush in [false, true] {
        let (_db, session) = catalog(flush).await?;
        let rows = session
            .query(
                "MATCH (p:Product {name: 'p3'}) \
                 RETURN p.desc_embedding[0] AS first, p.desc_embedding[1] AS second, \
                        p.desc_embedding[-1] AS last",
            )
            .await?;
        assert_eq!(rows.len(), 1, "flush={flush}");
        let row = &rows.rows()[0];
        assert!(
            (row.get::<f64>("first")? - 0.6).abs() < 1e-6,
            "flush={flush}"
        );
        assert!(
            (row.get::<f64>("second")? - 0.4).abs() < 1e-6,
            "flush={flush}"
        );
        assert_eq!(row.get::<f64>("last")?, 0.0, "flush={flush}");
    }
    Ok(())
}

/// The guide's recommendation query: average the viewed embeddings with
/// `reduce` over `e[i]`, then search with the average, excluding viewed items.
///
/// The guide excluded them with `NOT EXISTS((u)-[:VIEWED]->(product))`, the
/// pre-openCypher `exists()` function over a pattern, which fails at run time
/// ("UDF 'exists' not found"); it now uses the `EXISTS { ... }` subquery.
#[tokio::test]
async fn the_recommendation_example_averages_and_searches() -> Result<()> {
    for flush in [false, true] {
        let (_db, session) = catalog(flush).await?;
        let averaged = session
            .query(
                "MATCH (u:User {id: 1})-[:VIEWED]->(viewed:Product) \
                 WITH u, COLLECT(viewed.desc_embedding) AS viewed_embeddings \
                 WITH u, reduce(sum = [i IN range(0, 3) | 0.0], e IN viewed_embeddings | \
                   [i IN range(0, 3) | sum[i] + e[i]]) AS summed, \
                   size(viewed_embeddings) AS count \
                 RETURN [x IN summed | x / count] AS avg_embedding",
            )
            .await?;
        assert_eq!(
            floats(averaged.rows()[0].value("avg_embedding").unwrap()),
            vec![0.5, 0.5, 0.0, 0.0],
            "flush={flush}"
        );

        let recommended = session
            .query(
                "MATCH (u:User {id: 1})-[:VIEWED]->(viewed:Product) \
                 WITH u, COLLECT(viewed.desc_embedding) AS viewed_embeddings \
                 WITH u, reduce(sum = [i IN range(0, 3) | 0.0], e IN viewed_embeddings | \
                   [i IN range(0, 3) | sum[i] + e[i]]) AS summed, \
                   size(viewed_embeddings) AS count \
                 WITH u, [x IN summed | x / count] AS avg_embedding \
                 CALL uni.vector.query('Product', 'desc_embedding', avg_embedding, 20) \
                 YIELD node AS product, distance \
                 WHERE NOT EXISTS { (u)-[:VIEWED]->(product) } \
                 RETURN product.name AS name, distance ORDER BY distance LIMIT 10",
            )
            .await?;
        let names: Vec<String> = recommended
            .rows()
            .iter()
            .map(|r| r.get::<String>("name"))
            .collect::<std::result::Result<_, _>>()?;
        // p3 is nearest the average [0.5, 0.5, 0, 0]; p4 is the other unviewed product.
        assert_eq!(names, vec!["p3", "p4"], "flush={flush}");
    }
    Ok(())
}

/// The guide's duplicate-detection query: each input row searches with its own
/// vector, so each document gets its own neighbours.
#[tokio::test]
async fn vector_query_takes_its_query_vector_from_each_row() -> Result<()> {
    for flush in [false, true] {
        let (_db, session) = catalog(flush).await?;
        let rows = session
            .query(
                "MATCH (d:Product) WHERE d.name <> 'p4' \
                 CALL uni.vector.query('Product', 'desc_embedding', d.desc_embedding, 2) \
                 YIELD node AS similar, distance \
                 WHERE similar <> d \
                 RETURN d.name AS doc, similar.name AS near ORDER BY doc",
            )
            .await?;
        let pairs: Vec<(String, String)> = rows
            .rows()
            .iter()
            .map(|r| Ok((r.get::<String>("doc")?, r.get::<String>("near")?)))
            .collect::<Result<_>>()?;
        // Each product's nearest other product (p4 is orthogonal to all three,
        // so it has no unique nearest neighbour under cosine and is left out).
        let expected = [("p1", "p3"), ("p2", "p3"), ("p3", "p1")]
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .to_vec();
        assert_eq!(pairs, expected, "flush={flush}");
    }
    Ok(())
}
