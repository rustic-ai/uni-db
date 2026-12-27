// Rust guideline compliant
//! `(a {k: 1})` in a subquery compares a property of the outer `a`.
//!
//! The enclosing statement loads of an element the properties it reads. A key
//! of a property map inside a subquery was not counted, so when nothing else
//! read it the statement failed: "No field named a.k".

use uni_db::{DataType, Uni, Value};

/// A form with a property map, and the same with a `WHERE`.
const FORMS: &[(&str, &str)] = &[
    (
        "COLLECT { MATCH (a {k: 1})-[:T]->(b) RETURN b.k }",
        "COLLECT { MATCH (a)-[:T]->(b) WHERE a.k = 1 RETURN b.k }",
    ),
    (
        "COLLECT { MATCH (b)<-[:T]-(a {k: 1}) RETURN b.k }",
        "COLLECT { MATCH (b)<-[:T]-(a) WHERE a.k = 1 RETURN b.k }",
    ),
    (
        "COLLECT { MATCH (a {k: 1}) RETURN 7 }",
        "COLLECT { MATCH (a) WHERE a.k = 1 RETURN 7 }",
    ),
    (
        "COUNT { (a {k: 1})-[:T]->() }",
        "COUNT { MATCH (a)-[:T]->() WHERE a.k = 1 }",
    ),
    (
        "EXISTS { (a {k: 1})-[:T]->() }",
        "EXISTS { MATCH (a)-[:T]->() WHERE a.k = 1 }",
    ),
    (
        "EXISTS { MATCH (a {k: 1})-[:T]->(b) RETURN b }",
        "EXISTS { MATCH (a)-[:T]->(b) WHERE a.k = 1 }",
    ),
    (
        "EXISTS { MATCH (a {k: 1, s: 'one'})-[:T]->(b) }",
        "EXISTS { MATCH (a)-[:T]->(b) WHERE a.k = 1 AND a.s = 'one' }",
    ),
    (
        "[(a {k: 1})-[:T]->(b) | b.k]",
        "[(a)-[:T]->(b) WHERE a.k = 1 | b.k]",
    ),
    (
        "COLLECT { MATCH ()-[r {k: 5}]->(b) RETURN b.k }",
        "COLLECT { MATCH ()-[r]->(b) WHERE r.k = 5 RETURN b.k }",
    ),
    (
        "COUNT { MATCH (b) WHERE EXISTS { (a {k: 1})-[:T]->(b) } }",
        "COUNT { MATCH (b) WHERE EXISTS { MATCH (a)-[:T]->(b) WHERE a.k = 1 } }",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_property_map_in_a_subquery_reads_the_outer_element() -> anyhow::Result<()> {
    for (declared, flushed) in [(true, true), (true, false), (false, true), (false, false)] {
        let db = Uni::temporary().build().await?;
        if declared {
            db.schema()
                .label("N")
                .property_nullable("k", DataType::Int64)
                .property_nullable("s", DataType::String)
                .edge_type("T", &["N"], &["N"])
                .property_nullable("k", DataType::Int64)
                .apply()
                .await?;
        }
        db.session()
            .run(
                "CREATE (x:N {k: 1, s: 'one'}), (y:N {k: 2, s: 'two'}), \
                 (x)-[:T {k: 5}]->(y), (y)-[:T {k: 6}]->(x)",
            )
            .await?;
        if flushed {
            db.flush().await?;
        }
        let run = async |statement: String| -> anyhow::Result<Vec<Vec<Value>>> {
            let result = db
                .session()
                .query(&statement)
                .await
                .map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
            Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
        };
        for (map, plain) in FORMS {
            for (head, tail) in [
                ("MATCH (a:N)-[r:T]->() RETURN ", " AS o"),
                ("MATCH (a:N)-[r:T]->() WITH a, r RETURN ", " AS o"),
                (
                    "MATCH (a:N)-[r:T]->() WITH a, r, 1 AS one ORDER BY one RETURN one, ",
                    " AS o",
                ),
            ] {
                let mut got = run(format!("{head}{map}{tail}")).await?;
                let mut expected = run(format!("{head}{plain}{tail}")).await?;
                got.sort_by_key(|row| format!("{row:?}"));
                expected.sort_by_key(|row| format!("{row:?}"));
                assert_eq!(
                    got, expected,
                    "{head}{map} (declared: {declared}, flushed: {flushed})"
                );
                assert_ne!(expected[0], expected[1], "{plain} tells the rows apart");
            }
        }
    }
    Ok(())
}
