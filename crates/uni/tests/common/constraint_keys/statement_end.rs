// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement is held to the constraints as it leaves the graph, not as each
//! of its clauses does.
//!
//! A clause may leave a row that a later one completes, and give two rows one
//! key until the other has moved. What the statement leaves behind at its end
//! is refused as a whole when it violates a constraint.

// Rust guideline compliant

use std::time::Duration;

use anyhow::{Context, Result};
use futures::StreamExt;
use uni_common::core::schema::{Constraint, ConstraintTarget, ConstraintType};
use uni_db::{DataType, PromotePattern, Uni, UniError, Value};

use super::{rows, scalar, write};

/// What a rule asks of property `c`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rule {
    NotNull,
    Exists,
    /// `c > 0`.
    Check,
    /// Another entity holds `0.5`.
    Unique,
    /// Present, and another entity holds `0.5`.
    Key,
}

const RULES: [Rule; 5] = [
    Rule::NotNull,
    Rule::Exists,
    Rule::Check,
    Rule::Unique,
    Rule::Key,
];

impl Rule {
    /// A value of `c` that violates the rule.
    fn bad(self) -> &'static str {
        match self {
            Rule::NotNull | Rule::Exists | Rule::Key => "null",
            Rule::Check => "-1.0",
            Rule::Unique => "0.5",
        }
    }

    fn constraint(self, target: ConstraintTarget) -> Option<Constraint> {
        let properties = vec!["c".to_string()];
        let constraint_type = match self {
            Rule::NotNull => return None,
            Rule::Exists => ConstraintType::Exists {
                property: "c".to_string(),
            },
            Rule::Check => ConstraintType::Check {
                expression: "x.c > 0".to_string(),
            },
            Rule::Unique => ConstraintType::Unique { properties },
            Rule::Key => ConstraintType::NodeKey { properties },
        };
        Some(Constraint {
            name: "rule".to_string(),
            constraint_type,
            target,
            enabled: true,
        })
    }
}

/// `d1` and `d2` of `D`, `p1` of `P`, and one `B` from `d1` to `p1`, with `rule`
/// on property `c` of `D` or, for `edge`, of `B`.
async fn graph(rule: Rule, edge: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let required = |on: bool| on && rule == Rule::NotNull;
    let label = db
        .schema()
        .label("D")
        .property_nullable("n", DataType::String)
        .property_nullable("z", DataType::Float64);
    let label = if required(!edge) {
        label.property("c", DataType::Float64)
    } else {
        label.property_nullable("c", DataType::Float64)
    };
    let edge_type = label
        .label("P")
        .property_nullable("n", DataType::String)
        .edge_type("B", &["D"], &["P"])
        .property_nullable("z", DataType::Float64);
    let edge_type = if required(edge) {
        edge_type.property("c", DataType::Float64)
    } else {
        edge_type.property_nullable("c", DataType::Float64)
    };
    edge_type.apply().await?;
    let target = if edge {
        ConstraintTarget::EdgeType("B".into())
    } else {
        ConstraintTarget::Label("D".into())
    };
    if let Some(constraint) = rule.constraint(target) {
        db.schema_manager().add_constraint(constraint)?;
    }
    write(
        &db,
        &[
            "CREATE (d:D {n: 'd1', c: 0.5}), (:D {n: 'd2', c: 0.6}), (p:P {n: 'p1'}), \
           (d)-[:B {c: 0.5}]->(p)",
        ],
    )
    .await?;
    Ok(db)
}

/// Statements that write an entity `x` with `c` = `first`, and give it `last`
/// in a later clause or item.
fn shapes(edge: bool, first: &str, last: &str) -> Vec<(&'static str, String)> {
    let (from, new, old) = if edge {
        (
            "MATCH (d:D {n: 'd2'}), (p:P) ",
            "(d)-[x:B]->(p)",
            "MATCH (:D {n: 'd1'})-[x:B]->() ",
        )
    } else {
        ("", "(x:D {n: 'new'})", "MATCH (x:D {n: 'd1'}) ")
    };
    let within = if edge { "WITH d, p " } else { "" };
    let whole = if edge {
        format!("{{c: {last}}}")
    } else {
        format!("{{n: 'new', c: {last}}}")
    };
    let create = format!("{from}CREATE {new} SET x.c = {first}");
    let merge = format!("{from}MERGE {new}");
    vec![
        ("create, set", format!("{create} SET x.c = {last}")),
        (
            "create, add map",
            format!("{create} SET x += {{c: {last}}}"),
        ),
        ("create, set map", format!("{create} SET x = {whole}")),
        (
            "create, with, set",
            format!("{create} WITH x SET x.c = {last}"),
        ),
        (
            "create, set other, set",
            format!("{create} SET x.z = 1.0 SET x.c = {last}"),
        ),
        (
            "create, foreach set",
            format!("{create} FOREACH (i IN [1] | SET x.c = {last})"),
        ),
        (
            "merge, set",
            format!("{merge} SET x.c = {first} SET x.c = {last}"),
        ),
        (
            "merge on create",
            format!("{merge} ON CREATE SET x.c = {first}, x.c = {last}"),
        ),
        (
            "merge on create add map",
            format!("{merge} ON CREATE SET x += {{c: {last}}}"),
        ),
        (
            "merge on create other, set",
            format!("{merge} ON CREATE SET x.z = 2.0 SET x.c = {last}"),
        ),
        (
            "foreach create, set",
            format!("{from}FOREACH (i IN [1] | CREATE {new} SET x.c = {first} SET x.c = {last})"),
        ),
        (
            "foreach merge, set",
            format!("{from}FOREACH (i IN [1] | MERGE {new} SET x.c = {last})"),
        ),
        (
            "call create, set",
            format!(
                "{from}CALL {{ {within}CREATE {new} SET x.c = {first} RETURN x }} SET x.c = {last}"
            ),
        ),
        (
            "set, set",
            format!("{old}SET x.c = {first} SET x.c = {last}"),
        ),
        ("remove, set", format!("{old}REMOVE x.c SET x.c = {last}")),
    ]
}

/// Every `c` of the constrained entities, in order.
async fn values(db: &Uni, edge: bool) -> Result<Vec<Vec<Value>>> {
    let entity = if edge { "()-[x:B]->()" } else { "(x:D)" };
    rows(db, &format!("MATCH {entity} RETURN x.c AS c ORDER BY c")).await
}

#[tokio::test]
async fn a_statement_that_ends_valid_is_accepted_whatever_its_clauses_left() -> Result<()> {
    let mut wrong = Vec::new();
    for edge in [false, true] {
        for rule in RULES {
            for (name, cypher) in shapes(edge, rule.bad(), "1.0") {
                let db = graph(rule, edge).await?;
                let outcome = write(&db, &[&cypher]).await;
                let stored = values(&db, edge).await?;
                if outcome.is_err() || !stored.contains(&vec![Value::Float(1.0)]) {
                    wrong.push(format!(
                        "edge {edge} {rule:?} {name}: {outcome:?} {stored:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn a_statement_that_ends_invalid_is_refused_and_nothing_of_it_stays() -> Result<()> {
    let mut wrong = Vec::new();
    for edge in [false, true] {
        for rule in RULES {
            for (name, cypher) in shapes(edge, "1.0", rule.bad()) {
                // Its own value, for a rule about what others hold.
                if rule == Rule::Unique && matches!(name, "set, set" | "remove, set") {
                    continue;
                }
                let db = graph(rule, edge).await?;
                let before = values(&db, edge).await?;
                let session = db.session();
                let tx = session.tx().await?;
                let outcome = tx.execute(&cypher).await;
                let refused = matches!(outcome, Err(UniError::Constraint { .. }));
                // Its rows are in the transaction, which can only roll back.
                let commit = tx.commit().await;
                let kept = matches!(commit, Err(UniError::TransactionRollbackOnly))
                    && values(&db, edge).await? == before;
                if !refused || !kept {
                    wrong.push(format!(
                        "edge {edge} {rule:?} {name}: {outcome:?}, commit {commit:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn an_entity_the_statement_deletes_again_answers_for_nothing() -> Result<()> {
    for edge in [false, true] {
        for rule in RULES {
            let db = graph(rule, edge).await?;
            let before = values(&db, edge).await?;
            let (_, create) = shapes(edge, rule.bad(), rule.bad()).swap_remove(0);
            write(&db, &[&format!("{create} DELETE x")])
                .await
                .with_context(|| format!("edge {edge} {rule:?}"))?;
            assert_eq!(values(&db, edge).await?, before, "edge {edge} {rule:?}");
        }
    }
    Ok(())
}

/// Three vertices and three edges with `k` = 1, 2, 3, unique.
async fn numbered(flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("name", DataType::String)
        .property_nullable("k", DataType::Int64)
        .edge_type("R", &["N"], &["N"])
        .property_nullable("k", DataType::Int64)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE CONSTRAINT nk ON (n:N) ASSERT n.k IS UNIQUE",
            "CREATE CONSTRAINT rk ON ()-[r:R]-() ASSERT r.k IS UNIQUE",
            "UNWIND [['a', 1], ['b', 2], ['c', 3]] AS p \
             CREATE (n:N {name: p[0], k: p[1]})-[:R {k: p[1]}]->(n)",
        ],
    )
    .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

const VERTEX: &str = "(x:N)";
const EDGE: &str = "(n:N)-[x:R]->()";

/// `k` by the name of the vertex, for the vertices or for their edges.
async fn numbers(db: &Uni, pattern: &str) -> Result<Vec<Value>> {
    let name = if pattern == EDGE { "n.name" } else { "x.name" };
    let found = rows(db, &format!("MATCH {pattern} RETURN x.k ORDER BY {name}")).await?;
    Ok(found.into_iter().flatten().collect())
}

fn ints<const N: usize>(values: [i64; N]) -> Vec<Value> {
    values.into_iter().map(Value::Int).collect()
}

#[tokio::test]
async fn keys_may_move_between_entities_within_a_statement() -> Result<()> {
    for flushed in [false, true] {
        for pattern in [VERTEX, EDGE] {
            let db = numbered(flushed).await?;
            let place = format!("flushed {flushed}, {pattern}");
            write(&db, &[&format!("MATCH {pattern} SET x.k = x.k + 1")])
                .await
                .context(place.clone())?;
            assert_eq!(numbers(&db, pattern).await?, ints([2, 3, 4]), "{place}");
            // A swap: each takes the key of the other.
            let swap = format!(
                "MATCH {pattern} WHERE x.k IN [2, 3] SET x.k = CASE x.k WHEN 2 THEN 3 ELSE 2 END"
            );
            write(&db, &[&swap]).await.context(place.clone())?;
            assert_eq!(numbers(&db, pattern).await?, ints([3, 2, 4]), "{place}");
            // The keys given up are free, those taken are not.
            let set = |k: i64| format!("MATCH {pattern} WHERE x.k = 4 SET x.k = {k}");
            assert!(write(&db, &[&set(3)]).await.is_err(), "{place}: 3 is held");
            assert!(write(&db, &[&set(2)]).await.is_err(), "{place}: 2 is held");
            write(&db, &[&set(1)]).await.context(place)?;
        }
    }
    Ok(())
}

/// An entity whose key another took for a while still holds it afterwards.
#[tokio::test]
async fn a_key_shared_for_a_while_stays_with_its_first_holder() -> Result<()> {
    for flushed in [false, true] {
        for pattern in [VERTEX, EDGE] {
            let db = numbered(flushed).await?;
            let place = format!("flushed {flushed}, {pattern}");
            let session = db.session();
            let tx = session.tx().await?;
            // All three are written in this transaction, so its buffer has them.
            tx.execute(&format!("MATCH {pattern} SET x.k = x.k + 10"))
                .await?;
            tx.execute(&format!(
                "MATCH {pattern} WHERE x.k = 12 SET x.k = 11 SET x.k = 20"
            ))
            .await
            .with_context(|| place.clone())?;
            let taken = tx
                .execute(&format!("MATCH {pattern} WHERE x.k = 13 SET x.k = 11"))
                .await;
            assert!(
                matches!(taken, Err(UniError::Constraint { .. })),
                "{place}: {taken:?}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_key_is_free_for_what_replaces_its_holder() -> Result<()> {
    for flushed in [false, true] {
        let db = numbered(flushed).await?;
        write(
            &db,
            &["MATCH (x:N {name: 'a'}) CREATE (:N {name: 'a2', k: x.k}) DETACH DELETE x"],
        )
        .await?;
        assert_eq!(numbers(&db, VERTEX).await?, ints([1, 2, 3]));
        // Two new rows with one key are refused, whatever clause wrote them.
        for cypher in [
            "CREATE (:N {name: 'd', k: 9}), (:N {name: 'e', k: 9})",
            "UNWIND [9, 9] AS k CREATE (:N {name: 'd', k: k})",
            "CREATE (:N {name: 'd', k: 9}) WITH 1 AS one MATCH (x:N {name: 'b'}) SET x.k = 9",
        ] {
            assert!(write(&db, &[cypher]).await.is_err(), "{cypher}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_label_gained_is_checked_when_the_statement_ends() -> Result<()> {
    let db = graph(Rule::NotNull, false).await?;
    write(&db, &["CREATE (:P {n: 'p2'})"]).await?;
    let gain = "MATCH (x:P {n: 'p2'}) SET x:D";
    assert!(write(&db, &[gain]).await.is_err(), "c is missing");
    assert!(
        write(&db, &[&format!("{gain} SET x.z = 1.0")])
            .await
            .is_err(),
        "c is still missing"
    );
    write(&db, &[&format!("{gain} REMOVE x:D")]).await?;
    write(&db, &[&format!("{gain} SET x.c = 7.0")]).await?;
    assert_eq!(
        scalar(&db, "MATCH (x:P:D) RETURN x.c").await?,
        Value::Float(7.0)
    );
    Ok(())
}

/// `d1` of `D` with a `B` to `p1` of `P`, and `q1` of `Q`; `B` goes from `D` to
/// `P` only.
async fn connected(flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("D")
        .property("n", DataType::String)
        .label("P")
        .property("n", DataType::String)
        .label("Q")
        .property("n", DataType::String)
        .edge_type("B", &["D"], &["P"])
        .apply()
        .await?;
    write(
        &db,
        &["CREATE (:D {n: 'd1'})-[:B]->(:P {n: 'p1'}), (:Q {n: 'q1'})"],
    )
    .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

#[tokio::test]
async fn the_ends_of_a_relationship_are_checked_when_the_statement_ends() -> Result<()> {
    let edges = "MATCH ()-[r:B]->() RETURN count(r)";
    for flushed in [false, true] {
        for (cypher, left) in [
            ("MATCH (d:D), (q:Q) CREATE (d)-[:B]->(q) SET q:P", Some(2)),
            ("MATCH (d:D), (q:Q) MERGE (d)-[:B]->(q) SET q:P", Some(2)),
            (
                "MATCH (d:D) CREATE (d)-[:B]->(x) SET x:P, x.n = 'x'",
                Some(2),
            ),
            ("MATCH (d:D), (q:Q) CREATE (d)-[r:B]->(q) DELETE r", Some(1)),
            ("MATCH (p:P) REMOVE p:P SET p:P", Some(1)),
            ("MATCH (:D)-[r:B]->(p:P) REMOVE p:P DELETE r", Some(0)),
            ("MATCH (p:P) REMOVE p:P DETACH DELETE p", Some(0)),
            // The new end is in place, the old one is not.
            (
                "MATCH (d:D)-[r:B]->(p:P), (q:Q) REMOVE p:P CREATE (d)-[:B]->(q) SET q:P",
                None,
            ),
            ("MATCH (d:D), (q:Q) CREATE (d)-[:B]->(q)", None),
            ("MATCH (d:D) CREATE (d)-[:B]->(x)", None),
            (
                "MATCH (d:D) CREATE (d)-[:B]->(x:P {n: 'x'}) REMOVE x:P",
                None,
            ),
            ("MATCH (p:P) REMOVE p:P", None),
            ("MATCH (d:D) REMOVE d:D SET d.n = 'd2'", None),
        ] {
            let db = connected(flushed).await?;
            let outcome = {
                let tx = db.session().tx().await?;
                match tx.execute(cypher).await {
                    Ok(_) => tx.commit().await.map(|_| ()),
                    Err(e) => Err(e),
                }
            };
            let place = format!("flushed {flushed}, {cypher}: {outcome:?}");
            assert_eq!(outcome.is_ok(), left.is_some(), "{place}");
            if let Err(e) = outcome {
                assert!(
                    matches!(e, UniError::EdgeEndpointViolation { .. }),
                    "{place}"
                );
            }
            assert_eq!(
                scalar(&db, edges).await?,
                Value::Int(left.unwrap_or(1)),
                "{place}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_cursor_hands_out_no_row_of_a_refused_statement() -> Result<()> {
    for (cypher, valid) in [
        (
            "CREATE (x:D {n: 'new'}) SET x += {c: 1.0} RETURN x.c AS c",
            true,
        ),
        (
            "CREATE (x:D {n: 'new'}) SET x.z = 1.0 RETURN x.c AS c",
            false,
        ),
        (
            "CREATE (x:D {n: 'new'}) SET x += {c: 1.0} RETURN x.c AS c \
             UNION ALL CREATE (y:D {n: 'other'}) SET y += {c: 1.0} RETURN y.c AS c",
            true,
        ),
        (
            "CREATE (x:D {n: 'new'}) SET x += {c: 1.0} RETURN x.c AS c \
             UNION ALL CREATE (y:D {n: 'other'}) RETURN y.c AS c",
            false,
        ),
    ] {
        let db = graph(Rule::NotNull, false).await?;
        let session = db.session();
        let tx = session.tx().await?;
        let mut cursor = tx.query_with(cypher).cursor().await?;
        let mut handed_out = 0;
        let mut refused = false;
        while let Some(batch) = cursor.next_batch().await {
            match batch {
                Ok(rows) => handed_out += rows.len(),
                Err(UniError::Constraint { .. }) => refused = true,
                Err(e) => return Err(e.into()),
            }
        }
        assert_eq!((refused, handed_out > 0), (!valid, valid), "{cypher}");
        drop(cursor);
        assert_eq!(tx.commit().await.is_ok(), valid, "{cypher}");
    }
    Ok(())
}

#[tokio::test]
async fn a_profiled_statement_is_checked_as_any_other() -> Result<()> {
    let db = graph(Rule::NotNull, true).await?;
    let session = db.session();
    let create = "MATCH (d:D {n: 'd2'}), (p:P) CREATE (d)-[x:B]->(p)";
    let tx = session.tx().await?;
    tx.query_with(&format!("{create} SET x += {{c: 1.0}}"))
        .profile()
        .await?;
    let refused = tx.query_with(create).profile().await;
    assert!(matches!(refused, Err(UniError::Constraint { .. })));
    Ok(())
}

/// The action of a trigger runs after its commit, in no transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_action_of_a_trigger_is_one_statement() -> Result<()> {
    let db = graph(Rule::NotNull, true).await?;
    write(
        &db,
        &[
            r#"CALL uni.plugin.declareTrigger('t.good', 'CREATE ON :P',
               'MATCH (p:P), (d:D {n: "d2"}) WHERE id(p) = $vid
                CREATE (d)-[x:B]->(p) SET x += {c: 3.0}')"#,
            // Its first row is valid, its second is not.
            r#"CALL uni.plugin.declareTrigger('t.bad', 'CREATE ON :P',
               'MATCH (p:P), (d:D {n: "d2"}) WHERE id(p) = $vid
                UNWIND [4.0, null] AS c CREATE (d)-[x:B]->(p) SET x.c = c')"#,
            "CREATE (:P {n: 'p2'})",
        ],
    )
    .await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !values(&db, true).await?.contains(&vec![Value::Float(3.0)]) {
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "the valid action wrote nothing"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Both ran for the same commit; the refused one leaves no row behind.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        values(&db, true).await?,
        [vec![Value::Float(0.5)], vec![Value::Float(3.0)]]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_moves_keys_between_rows() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("k", DataType::Int64)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE CONSTRAINT nk ON (n:N) ASSERT n.k IS UNIQUE",
            "CREATE (:N {ext_id: 'a', k: 1}), (:N {ext_id: 'b', k: 2})",
        ],
    )
    .await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute("MATCH (x:N) SET x.k = 3 - x.k").await?;
    tx.commit().await?;
    let options = uni_db::PromoteOptions::with_upsert();
    db.promote_from_fork_with_options("f", &[PromotePattern::label("N")], &options)
        .await?;
    assert_eq!(
        rows(&db, "MATCH (x:N) RETURN x.ext_id, x.k ORDER BY x.k").await?,
        [
            vec![Value::String("b".into()), Value::Int(1)],
            vec![Value::String("a".into()), Value::Int(2)],
        ]
    );
    Ok(())
}
