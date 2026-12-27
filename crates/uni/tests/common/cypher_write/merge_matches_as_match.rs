//! `MERGE` creates its pattern exactly when `MATCH` of that pattern finds
//! nothing, whether or not the pattern names its elements.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Transaction, Uni};

async fn graph(declared: bool, flushed: bool) -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    if declared {
        let mut schema = db.schema();
        for label in ["A", "B", "C", "X", "D"] {
            schema = schema
                .label(label)
                .property_nullable("k", DataType::Int64)
                .done();
        }
        let all = ["A", "B", "C", "X", "D"];
        schema
            .edge_type("T", &all, &all)
            .property_nullable("w", DataType::Int64)
            .apply()
            .await?;
    }
    db.session()
        .run(
            "CREATE (a:A {k: 1})-[:T {w: 1}]->(:B {k: 1}), (a)-[:T]->(:B:X {k: 2}), \
             (a)-[:T]->(c:C {k: 1}), (a)-[:T]->(:A {k: 9}), (c)-[:T]->(:B {k: 3}), \
             (:D {k: 1})",
        )
        .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

async fn count(tx: &Transaction, from: &str) -> Result<i64> {
    let rows = tx.query(&format!("{from} RETURN count(*) AS c")).await?;
    Ok(rows.rows()[0].get("c")?)
}

/// The patterns: each end bound, named or unnamed, by label and property, in
/// both orders of writing, and a middle node.
fn patterns() -> Vec<(&'static str, String)> {
    let mut all = Vec::new();
    let labels = [":B", ":C", ":X", ":D", ":B:X", ":X:B", ":C:B"];
    for name in ["", "e"] {
        for label in labels {
            for properties in ["", " {k: 1}", " {k: 2}", " {k: 7}"] {
                let end = format!("({name}{label}{properties})");
                for relationship in ["[:T]", "[:T {w: 1}]"] {
                    all.push(("MATCH (a:A {k: 1})", format!("(a)-{relationship}->{end}")));
                    all.push(("MATCH (a:A {k: 1})", format!("{end}<-{relationship}-(a)")));
                }
                for start in ["(:A)", "(:A {k: 1})", "(:A {k: 9})", "(s:A {k: 9})"] {
                    all.push(("", format!("{start}-[:T]->{end}")));
                }
                all.push((
                    "MATCH (a:A {k: 1})",
                    format!("(a)-[:T]->{end}-[:T]->(:B {{k: 3}})"),
                ));
                all.push(("MATCH (a:A {k: 1})", format!("p = (a)-[:T]->{end}")));
            }
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_creates_exactly_what_match_does_not_find() -> Result<()> {
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = graph(declared, flushed).await?;
        for (bound, pattern) in patterns() {
            let tx = db.session().tx().await?;
            let found = count(&tx, &format!("{bound} MATCH {pattern}")).await?;
            let before = count(&tx, "MATCH ()-[r]->()").await?;
            let merged = tx
                .query(&format!("{bound} MERGE {pattern} RETURN count(*) AS c"))
                .await;
            let rows = match merged {
                Ok(rows) => rows.rows()[0].get::<i64>("c")?,
                Err(e) => {
                    wrong.push(format!("{declared} {flushed} {bound} {pattern}: {e}"));
                    continue;
                }
            };
            let created = count(&tx, "MATCH ()-[r]->()").await? - before;
            let hops = if found == 0 {
                i64::try_from(pattern.matches(":T").count())?
            } else {
                0
            };
            let after = count(&tx, &format!("{bound} MATCH {pattern}")).await?;
            if created != hops || rows != found.max(1) || after != found.max(1) {
                wrong.push(format!(
                    "{declared} {flushed} {bound} {pattern}: found {found}, created {created} \
                     relationships, {rows} rows, then found {after}"
                ));
            }
            tx.rollback();
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}
