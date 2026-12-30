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

/// Patterns of several relationships that a walk could match only by using one
/// relationship twice, and some that the graph holds.
fn patterns_of_several_relationships() -> Vec<(&'static str, String)> {
    let mut all = Vec::new();
    for nodes in [["", "", ""], ["b", "c", "d"]] {
        for relationships in [["", "", ""], ["r1", "r2", "r3"]] {
            let [b, c, d] = nodes;
            let [r1, r2, r3] = relationships;
            for (bound, a) in [("MATCH (a:A {k: 1})", "(a)"), ("", "(:A {k: 1})")] {
                for rest in [
                    format!("-[{r1}:T]->({b}:B {{k: 1}})<-[{r2}:T]-({c}:A)"),
                    format!("-[{r1}:T]-({b}:B {{k: 1}})-[{r2}:T]-({c}:A)"),
                    format!("-[{r1}:T]->({b}:C {{k: 1}})<-[{r2}:T]-({c}:A)"),
                    format!("-[{r1}:T]->({b}:C)-[{r2}:T]->({c}:B {{k: 3}})<-[{r3}:T]-({d}:C)"),
                    // The graph holds these two once.
                    format!("-[{r1}:T]->({b}:C)-[{r2}:T]->({c}:B {{k: 3}})"),
                    format!("-[{r1}:T]-({b}:C)-[{r2}:T]-({c}:B {{k: 3}})"),
                ] {
                    all.push((bound, format!("{a}{rest}")));
                }
            }
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_creates_exactly_what_match_does_not_find() -> Result<()> {
    check_law(&patterns()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_of_several_relationships_creates_what_match_does_not_find() -> Result<()> {
    check_law(&patterns_of_several_relationships()).await
}

async fn check_law(patterns: &[(&str, String)]) -> Result<()> {
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = graph(declared, flushed).await?;
        for (bound, pattern) in patterns {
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

/// `MERGE` creates its whole pattern when only a walk that uses a relationship
/// twice would match it.
///
/// Relationships are unique within a pattern (openCypher 9), so the counts
/// follow from the stored graph and the pattern alone: what was stored, plus
/// each unbound node and each relationship of the pattern.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_does_not_match_one_relationship_twice() -> Result<()> {
    let one = "CREATE (:A)-[:R]->(:B)";
    let cycle = "CREATE (a:A)-[:R]->(b:B), (b)-[:R]->(a)";
    let mut wrong = Vec::new();
    for declared in [false, true] {
        for flushed in [false, true] {
            // Stored graph, statement, then rows, nodes and relationships.
            for (stored, merge, want) in [
                (one, "MERGE (a:A)-[:R]->(b:B)<-[:R]-(c:A)", [1, 5, 3]),
                (one, "MERGE (:A)-[:R]->(:B)<-[:R]-(:A)", [1, 5, 3]),
                (one, "MERGE (a:A)-[r:R]->(b:B)<-[q:R]-(c:A)", [1, 5, 3]),
                (
                    one,
                    "MATCH (a:A) MERGE (a)-[:R]->(b:B)<-[:R]-(c:A)",
                    [1, 4, 3],
                ),
                (
                    one,
                    "MATCH (a:A), (b:B) MERGE (x:A)-[:R]->(b)<-[:R]-(a)",
                    [1, 3, 3],
                ),
                // The first and the third relationship would be the same.
                (
                    cycle,
                    "MERGE (a:A)-[:R]->(b:B)-[:R]->(c:A)-[:R]->(d:B)",
                    [1, 6, 5],
                ),
                (
                    "CREATE (a:A)-[:R]->(a)",
                    "MATCH (a:A) MERGE (a)-[:R]->(a)-[:R]->(a)",
                    [1, 1, 3],
                ),
                // Stored with two relationships, it matches from either side.
                (
                    "CREATE (:A)-[:R]->(:B)<-[:R]-(:A)",
                    "MERGE (a:A)-[:R]->(b:B)<-[:R]-(c:A)",
                    [2, 3, 2],
                ),
            ] {
                let db = Uni::temporary().build().await?;
                if declared {
                    db.schema()
                        .label("A")
                        .label("B")
                        .edge_type("R", &["A", "B"], &["A", "B"])
                        .apply()
                        .await?;
                }
                db.session().run(stored).await?;
                if flushed {
                    db.flush().await?;
                }
                let tx = db.session().tx().await?;
                let got = [
                    count(&tx, merge).await?,
                    count(&tx, "MATCH (n)").await?,
                    count(&tx, "MATCH ()-[r]->()").await?,
                ];
                tx.rollback();
                if got != want {
                    wrong.push(format!(
                        "declared {declared}, flushed {flushed}, {stored}; {merge}: \
                         rows, nodes and relationships {got:?}, want {want:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}
