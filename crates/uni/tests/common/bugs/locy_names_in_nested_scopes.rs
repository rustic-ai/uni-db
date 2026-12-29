// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A name that a Locy rule binds can be read at any depth of an expression: in
//! a subquery, a comprehension, a quantifier, `reduce` and a map projection.
//!
//! A value from `IS .. TO` lives in a column with another name, and an `ALONG`
//! value is written out where it is read. Neither reached a nested scope, so
//! the rule failed with "not defined" or "no field named".

use anyhow::{Result, ensure};
use uni_db::Uni;

const RULES: &str = "CREATE RULE e AS MATCH (x:N)-[:R]->(m:N) YIELD KEY x, m.k AS v\n";

async fn graph() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:N {k: 1})-[:R {w: 5}]->(:N {k: 2})-[:R {w: 6}]->(:N {k: 3}), \
         (:M {v: 2}), (:M {v: 9}), (:M {v: 5})",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

/// Runs each rule `r` and checks its rows `x.k -> n`, unflushed and flushed.
async fn answers(cases: &[(&str, &[&str])]) -> Result<()> {
    let db = graph().await?;
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (rule, want) in cases {
            let program = format!("{RULES}{rule}\nQUERY r RETURN x.k AS k, n");
            let got = match db.session().locy(&program).await {
                Ok(done) => {
                    let mut got: Vec<String> = done
                        .command_results
                        .iter()
                        .filter_map(|result| match result {
                            uni_locy::CommandResult::Query(rows) => Some(rows),
                            _ => None,
                        })
                        .flatten()
                        .map(|row| format!("{} {}", row["k"], row["n"]))
                        .collect();
                    got.sort();
                    got
                }
                Err(e) => vec![format!("error: {e}")],
            };
            if got != *want {
                wrong.push(format!(
                    "flushed={flushed} {rule}\n  {got:?}\n  not {want:?}"
                ));
            }
        }
    }
    ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn a_condition_reads_a_value_of_another_rule_at_any_depth() -> Result<()> {
    const HEAD: &str = "CREATE RULE r AS MATCH (x:N) WHERE x IS e TO v, ";
    let rule = |condition: &str| format!("{HEAD}{condition} YIELD KEY x, 1 AS n");
    let conditions = [
        "EXISTS { MATCH (q:M) WHERE q.v = v }",
        "EXISTS { MATCH (q:M {v: v}) }",
        "EXISTS { MATCH (q:M) WHERE q.v = v AND x.k = 1 }",
        "COUNT { MATCH (q:M) WHERE q.v = v } = 1",
        "COLLECT { MATCH (q:M) WHERE q.v = v RETURN q.v } = [2]",
        "NOT EXISTS { MATCH (q:M) WHERE q.v = v + 1 } AND v = 2",
        "ANY(q IN [1, 2] WHERE q = v)",
        "size([q IN [1, 2] WHERE q = v]) = 1",
        "size([(x)-[:R]->(z) WHERE z.k = v AND v = 2 | z]) = 1",
        "size([(x)-[:R]->(z {k: v}) WHERE x.k = 1 | z]) = 1",
        "EXISTS { MATCH (q:M) WHERE ANY(i IN [0, 1] WHERE q.v = v + i) }",
        "EXISTS { MATCH (q:M) WHERE EXISTS { MATCH (o:M) WHERE o.v = v AND o.v = q.v } }",
    ];
    let rules: Vec<String> = conditions.iter().map(|c| rule(c)).collect();
    let cases: Vec<(&str, &[&str])> = rules.iter().map(|r| (r.as_str(), &["1 1"][..])).collect();
    answers(&cases).await
}

#[tokio::test]
async fn a_yield_reads_a_value_of_another_rule_at_any_depth() -> Result<()> {
    const BODY: &str = "CREATE RULE r AS MATCH (x:N) WHERE x IS e TO v YIELD KEY x, ";
    let rule = |value: &str| format!("{BODY}{value} AS n");
    let values: [(&str, &[&str]); 8] = [
        ("COUNT { MATCH (q:M) WHERE q.v = v }", &["1 1", "2 0"]),
        ("[i IN [1, 2] | i + v]", &["1 [3, 4]", "2 [4, 5]"]),
        ("reduce(t = 0, i IN [1, 2] | t + i * v)", &["1 6", "2 9"]),
        ("x{.k, v}.v", &["1 2", "2 3"]),
        // The name of a loop hides the rule's, and only inside the loop.
        ("[v IN [7] | v] + v", &["1 [7, 2]", "2 [7, 3]"]),
        (
            "[i IN [1] | [v IN [i] | v] + v]",
            &["1 [[1, 2]]", "2 [[1, 3]]"],
        ),
        ("[(x)-[:R]->(z) | z.k + v]", &["1 [4]", "2 [6]"]),
        ("size([(x)-[:R]->(z {k: v}) | z])", &["1 1", "2 1"]),
    ];
    let rules: Vec<(String, &[&str])> = values.iter().map(|(v, want)| (rule(v), *want)).collect();
    let cases: Vec<(&str, &[&str])> = rules.iter().map(|(r, want)| (r.as_str(), *want)).collect();
    answers(&cases).await
}

/// An `ALONG` value is written out where it is read. A loop there may use the
/// name of a variable that the value reads, and must not take it over.
#[tokio::test]
async fn an_along_value_is_read_at_any_depth() -> Result<()> {
    const BODY: &str = "CREATE RULE r AS MATCH (x:N)-[g:R]->(y:N) ALONG w = g.w YIELD KEY x, ";
    let rule = |value: &str| format!("{BODY}{value} AS n");
    let values: [(&str, &[&str]); 7] = [
        ("COUNT { MATCH (q:M) WHERE q.v = w }", &["1 1", "2 0"]),
        (
            "COUNT { MATCH (q:M) WHERE q.v = w AND y.k = 2 }",
            &["1 1", "2 0"],
        ),
        ("[i IN [1, 2] | i + w]", &["1 [6, 7]", "2 [7, 8]"]),
        ("[g IN [1, 2] | g + w]", &["1 [6, 7]", "2 [7, 8]"]),
        ("reduce(g = 0, i IN [1, 2] | g + i * w)", &["1 15", "2 18"]),
        ("size([g IN [5] WHERE g = w])", &["1 1", "2 0"]),
        ("[(x)-[:R]->(z) | z.k + w]", &["1 [7]", "2 [9]"]),
    ];
    let rules: Vec<(String, &[&str])> = values.iter().map(|(v, want)| (rule(v), *want)).collect();
    let cases: Vec<(&str, &[&str])> = rules.iter().map(|(r, want)| (r.as_str(), *want)).collect();
    answers(&cases).await
}
