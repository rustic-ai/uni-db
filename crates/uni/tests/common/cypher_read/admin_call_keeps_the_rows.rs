// Rust guideline compliant
//! A statement that also calls an administrative procedure matches the rows it
//! matches without the call.
//!
//! Such a statement is evaluated clause by clause, not as one plan. The filter
//! of an `OPTIONAL MATCH` was then a second implementation, which took any row
//! that lacked one of the clause's names for one already without a match, and
//! kept it: `WHERE` had no effect, and a relationship bound before was any
//! relationship.

use uni_db::{DataType, Uni};

/// What is matched, and what is returned of it.
const STATEMENTS: &[(&str, &str)] = &[
    (
        "MATCH (a:D)-[r:L]->(b:D) OPTIONAL MATCH (:D)-[r]-(b)",
        "a.n, b.n, r.n",
    ),
    (
        "MATCH (a:D)-[r:L]->(b:D) OPTIONAL MATCH (c:D)-[r]-(b)",
        "a.n, b.n, c.n",
    ),
    (
        "MATCH (a:D)-[r:L]->(b:D) OPTIONAL MATCH (b)-[r]->(c)",
        "a.n, b.n, c.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c:D) WHERE c.n > 5",
        "a.n, c.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c:D) WHERE c.n = 3",
        "a.n, c.n, c",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[r:L|H]->(c:D) WHERE c.n > a.n",
        "a.n, c.n, type(r)",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[r]->() WHERE r.n = 2",
        "a.n, r.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:L]->(b)-[:H]->(c) WHERE c.n = 2",
        "a.n, b.n, c.n",
    ),
    (
        "MATCH (a:D) UNWIND [1, 2] AS x OPTIONAL MATCH (a)-[:H]->(c) WHERE c.n = x",
        "a.n, x, c.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c) WHERE EXISTS { (c)-[:L]->({n: 1}) }",
        "a.n, c.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (b:D) WHERE b.n = a.n + 1",
        "a.n, b.n",
    ),
    ("OPTIONAL MATCH (a:D) WHERE a.n > 7", "a.n, a"),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c) WHERE c.n = 2 \
         OPTIONAL MATCH (c)-[:L]->(d) WHERE d.n = 3",
        "a.n, c.n, d.n",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c) WHERE c.n > 5 WITH a, c WHERE c IS NULL",
        "a.n, c",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[:H]->(c) WHERE c.n > 2 WITH a, count(c) AS k",
        "a.n, k",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH p = (a)-[:H]->(c) WHERE c.n = 3",
        "a.n, length(p)",
    ),
    (
        "MATCH (a:D) OPTIONAL MATCH (a)-[r:H*1..2]->(c) WHERE c.n = 3",
        "a.n, size(r), c.n",
    ),
    ("MATCH (a:D) WHERE a.n > 1", "a.n, a.t"),
    (
        "MATCH (a:D)-[r]->(b) WHERE type(r) = 'H' AND b.n <> a.n",
        "a.n, r.n, b.n",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_administrative_call_keeps_the_rows() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for (declared, flushed) in [(true, true), (true, false), (false, true), (false, false)] {
        let db = Uni::temporary().build().await?;
        if declared {
            db.schema()
                .label("D")
                .property_nullable("n", DataType::Int64)
                .property_nullable("t", DataType::String)
                .edge_type("L", &["D"], &["D"])
                .property_nullable("n", DataType::Int64)
                .edge_type("H", &["D"], &["D"])
                .property_nullable("n", DataType::Int64)
                .apply()
                .await?;
        }
        db.session()
            .run(
                "CREATE (a:D {n: 1, t: 'a'}), (b:D {n: 2, t: 'b'}), (c:D {n: 3, t: 'c'}), \
                 (a)-[:L {n: 1}]->(b), (b)-[:L {n: 2}]->(c), (c)-[:L {n: 3}]->(a), \
                 (b)-[:H {n: 1}]->(b), (b)-[:H {n: 2}]->(c), (a)-[:H {n: 4}]->(c)",
            )
            .await?;
        if flushed {
            db.flush().await?;
        }
        for (matched, returned) in STATEMENTS {
            let mut rows = Vec::new();
            // The call yields one row.
            for call in ["", " CALL uni.admin.compactionStatus() YIELD l1_runs"] {
                let statement = format!("{matched}{call} RETURN {returned}");
                rows.push(match db.session().query(&statement).await {
                    Ok(result) => {
                        let mut rows: Vec<String> = result
                            .rows()
                            .iter()
                            .map(|row| {
                                row.values()
                                    .iter()
                                    .map(|v| serde_json::Value::from(v.clone()).to_string())
                                    .collect::<Vec<_>>()
                                    .join(" | ")
                            })
                            .collect();
                        rows.sort();
                        rows
                    }
                    Err(e) => vec![format!("failed: {e}")],
                });
            }
            if rows[0] != rows[1] || rows[0][0].starts_with("failed") {
                wrong.push(format!(
                    "{matched} RETURN {returned} (declared: {declared}, flushed: {flushed})\n  \
                     {:?}\n  with the call {:?}",
                    rows[0], rows[1]
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}
