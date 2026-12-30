// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Integration tests for DERIVE visibility in trailing Cypher commands.
//!
//! These tests verify that trailing Cypher queries within a Locy program
//! can see edges materialized by preceding DERIVE commands, both at the
//! session level and the transaction level.
//!
//! # Bug context
//!
//! Session-level `session.locy()` sets `collect_derive: true` and
//! `tx_l0_override: None`. DERIVE commands collect mutation ASTs without
//! executing them. Trailing Cypher calls `execute_cypher_read()` which
//! reads the committed DB only — no ephemeral L0 overlay exists.

use std::collections::HashMap;

use anyhow::Result;
use uni_common::{TemporalValue, Value};
use uni_db::{DataType, Uni, locy::CommandResult};

type FactRow = HashMap<String, Value>;

/// Extract rows from the last command result, expecting it to be a Cypher variant.
fn cypher_rows(result: &uni_db::locy::LocyResult) -> &[FactRow] {
    match result.command_results.last().expect("no command results") {
        CommandResult::Cypher(rows) => rows,
        other => panic!("expected trailing Cypher, got {other:?}"),
    }
}

// ── Group 1: Session-level — trailing Cypher sees DERIVE edges ───────────

#[tokio::test]
async fn test_session_trailing_cypher_sees_derive_edges() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH (a:X)-[:LINKED]->(b:X) \
             RETURN a.name AS src, b.name AS dst",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(
        !rows.is_empty(),
        "trailing Cypher after DERIVE should see derived edges (got 0 rows)"
    );
    assert_eq!(rows.len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_session_trailing_cypher_after_derive_counts_edges() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})-[:R]->(:X {name: 'C'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH ()-[r:LINKED]->() RETURN count(r) AS cnt",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(!rows.is_empty(), "trailing Cypher should return rows");
    let cnt = rows[0]
        .get("cnt")
        .expect("missing 'cnt' column")
        .as_i64()
        .expect("cnt should be i64");
    assert_eq!(cnt, 2, "expected 2 derived :LINKED edges, got {cnt}");
    Ok(())
}

#[tokio::test]
async fn test_session_trailing_cypher_joins_derived_and_existing() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})-[:R]->(:X {name: 'C'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH (a:X)-[:LINKED]->(b:X)-[:R]->(c:X) \
             RETURN a.name AS src, c.name AS dst",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(
        !rows.is_empty(),
        "trailing Cypher should join derived :LINKED edges with existing :R edges"
    );
    // A -[:LINKED]-> B -[:R]-> C
    assert_eq!(rows.len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_session_multiple_derives_then_trailing_cypher() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})-[:R]->(:X {name: 'C'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE l1 AS \
               MATCH (a:X)-[:R]->(b:X) DERIVE (a)-[:LINK1]->(b) \n\
             CREATE RULE l2 AS \
               MATCH (a:X)-[:R]->(b:X) DERIVE (a)-[:LINK2]->(b) \n\
             DERIVE l1 \n\
             DERIVE l2 \n\
             MATCH (a:X)-[:LINK1]->(b:X)-[:LINK2]->(c:X) \
             RETURN a.name AS src, c.name AS dst",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(
        !rows.is_empty(),
        "trailing Cypher should see edges from both DERIVE commands"
    );
    Ok(())
}

#[tokio::test]
async fn test_session_query_then_derive_then_cypher() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE linked AS \
               MATCH (a:X)-[:R]->(b:X) YIELD KEY a, KEY b \n\
             CREATE RULE derive_d AS \
               MATCH (a:X)-[:R]->(b:X) DERIVE (a)-[:D]->(b) \n\
             QUERY linked WHERE a = a RETURN a.name AS n \n\
             DERIVE derive_d \n\
             MATCH ()-[r:D]->() RETURN count(r) AS cnt",
        )
        .await?;

    assert!(
        result.command_results.len() >= 3,
        "expected 3+ command results, got {}",
        result.command_results.len()
    );

    // QUERY result (command 0)
    let query_rows = match &result.command_results[0] {
        CommandResult::Query(rows) => rows,
        other => panic!("expected Query, got {other:?}"),
    };
    assert!(!query_rows.is_empty(), "QUERY should return rows");

    // Trailing Cypher (last) should see derived :D edges
    let rows = cypher_rows(&result);
    assert!(
        !rows.is_empty(),
        "trailing Cypher should see derived :D edges"
    );
    Ok(())
}

// ── Group 2: Transaction-level — verify DERIVE visibility in tx.locy() ──

#[tokio::test]
async fn test_tx_trailing_cypher_sees_derive_edges() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    let tx = session.tx().await?;
    let result = tx
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH (a:X)-[:LINKED]->(b:X) \
             RETURN a.name AS src, b.name AS dst",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(
        !rows.is_empty(),
        "tx trailing Cypher after DERIVE should see derived edges (got 0 rows)"
    );

    tx.commit().await?;

    let check = session
        .query("MATCH ()-[:LINKED]->() RETURN count(*) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(cnt, 1, "committed DERIVE edges should persist");
    Ok(())
}

#[tokio::test]
async fn test_tx_derive_then_cypher_then_commit_persists() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})-[:R]->(:X {name: 'C'})")
        .await?;
    tx.commit().await?;

    let tx = session.tx().await?;
    let result = tx
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH ()-[r:LINKED]->() RETURN count(r) AS cnt",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(!rows.is_empty(), "tx trailing Cypher should return rows");

    tx.commit().await?;

    let check = session
        .query("MATCH ()-[:LINKED]->() RETURN count(*) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(cnt, 2, "committed DERIVE edges should persist");
    Ok(())
}

// ── Group 3: Session DERIVE + tx.apply() roundtrip ──────────────────────

#[tokio::test]
async fn test_session_derive_apply_then_query_sees_edges() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link",
        )
        .await?;

    let derived = result
        .derived_fact_set
        .clone()
        .expect("session DERIVE should produce DerivedFactSet");
    assert!(!derived.is_empty());

    let tx = session.tx().await?;
    let apply_result = tx.apply(derived).await?;
    assert!(apply_result.facts_applied > 0);
    tx.commit().await?;

    let check = session
        .query("MATCH ()-[:LINKED]->() RETURN count(*) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(cnt, 1, "applied DERIVE edges should be visible");
    Ok(())
}

#[tokio::test]
async fn test_session_derive_without_apply_does_not_persist() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    let result = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link",
        )
        .await?;

    assert!(result.derived_fact_set.is_some());

    let check = session
        .query("MATCH ()-[:LINKED]->() RETURN count(*) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(cnt, 0, "DERIVE without apply should not persist edges");
    Ok(())
}

// ── Group 4: Edge cases ─────────────────────────────────────────────────

#[tokio::test]
async fn test_session_derive_empty_result_then_cypher() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    // No data — DERIVE matches nothing

    let result = db
        .session()
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link \n\
             MATCH ()-[r:LINKED]->() RETURN count(r) AS cnt",
        )
        .await?;

    let rows = cypher_rows(&result);
    assert!(!rows.is_empty());
    let cnt = rows[0]
        .get("cnt")
        .expect("missing 'cnt' column")
        .as_i64()
        .expect("cnt should be i64");
    assert_eq!(cnt, 0, "empty DERIVE should correctly produce 0 edges");
    Ok(())
}

#[tokio::test]
async fn test_session_derive_does_not_leak_to_next_locy_call() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    // First call: DERIVE collects edges
    let _result1 = session
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link",
        )
        .await?;

    // Second call: fresh evaluation should NOT see edges from first call
    let check = session
        .query("MATCH ()-[r:LINKED]->() RETURN count(r) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(
        cnt, 0,
        "ephemeral L0 from first locy() should not leak to second locy() call"
    );
    Ok(())
}

#[tokio::test]
async fn test_session_derive_isolation_between_sessions() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session1 = db.session();
    let tx = session1.tx().await?;
    tx.execute("CREATE (:X {name: 'A'})-[:R]->(:X {name: 'B'})")
        .await?;
    tx.commit().await?;

    // Session 1 derives but does not apply
    let _result = session1
        .locy(
            "CREATE RULE link AS \
               MATCH (a:X)-[:R]->(b:X) \
               DERIVE (a)-[:LINKED]->(b) \n\
             DERIVE link",
        )
        .await?;

    // Session 2 should see nothing
    let session2 = db.session();
    let check = session2
        .query("MATCH ()-[:LINKED]->() RETURN count(*) AS cnt")
        .await?;
    let cnt = check.rows()[0].get::<i64>("cnt")?;
    assert_eq!(
        cnt, 0,
        "DERIVE in session1 should not be visible to session2"
    );
    Ok(())
}

// Rust guideline compliant

// ── Group 5: NEW node properties ─────────────────────────────────────────

const NEW_NODE_RULE: &str = "CREATE RULE categorize AS \
       MATCH (c:City) \
       DERIVE (NEW x:Country {name: c.country, tags: [c.name, 'derived'], size: c.pop * 2})\
       <-[:IN]-(c) \n\
     DERIVE categorize";

async fn cities(session: &uni_db::Session) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(
        "CREATE (:City {name: 'Paris', country: 'France', pop: 2}), \
                (:City {name: 'Lyon', country: 'France', pop: 1})",
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// A NEW node's properties are evaluated against the matched row and stored,
/// one node per matched row.
#[tokio::test]
async fn test_derive_new_node_stores_its_properties() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    cities(&session).await?;

    // Visible to the program's trailing Cypher.
    let result = session
        .locy(&format!(
            "{NEW_NODE_RULE} \n\
             MATCH (x:Country)<-[:IN]-(c:City) \
             RETURN x.name AS name, x.tags AS tags, x.size AS size, c.name AS city \
             ORDER BY city"
        ))
        .await?;
    let rows = cypher_rows(&result);
    assert_eq!(rows.len(), 2, "one NEW node per matched row: {rows:?}");
    assert_eq!(rows[0].get("name"), Some(&Value::String("France".into())));
    assert_eq!(
        rows[0].get("tags"),
        Some(&Value::List(vec![
            Value::String("Lyon".into()),
            Value::String("derived".into())
        ]))
    );
    assert_eq!(rows[0].get("size"), Some(&Value::Int(2)));
    assert_eq!(rows[1].get("size"), Some(&Value::Int(4)));

    // Reported in the derived fact set and persisted by `tx.apply`.
    let result = session.locy(NEW_NODE_RULE).await?;
    let derived = result
        .derived_fact_set
        .clone()
        .expect("session DERIVE should produce DerivedFactSet");
    let countries = derived
        .vertices
        .get("Country")
        .expect("NEW Country vertices");
    assert_eq!(countries.len(), 2);
    assert!(
        countries
            .iter()
            .all(|p| p.get("name") == Some(&Value::String("France".into()))),
        "derived vertices carry their properties: {countries:?}"
    );
    let tx = session.tx().await?;
    tx.apply(derived).await?;
    tx.commit().await?;
    let check = session
        .query("MATCH (x:Country) RETURN x.name AS name, x.size AS size ORDER BY size")
        .await?;
    let rows = check.rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<String>("name")?, "France");
    assert_eq!(rows[1].get::<i64>("size")?, 4);
    Ok(())
}

/// The transaction path writes the properties directly.
#[tokio::test]
async fn test_tx_derive_new_node_stores_its_properties() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    cities(&session).await?;

    let tx = session.tx().await?;
    tx.locy(NEW_NODE_RULE).await?;
    // A temporal value keeps its type.
    tx.execute("MATCH (c:City {name: 'Paris'}) SET c.founded = date('0300-01-01')")
        .await?;
    tx.locy(
        "CREATE RULE founding AS MATCH (c:City) WHERE c.founded IS NOT NULL \
           DERIVE (NEW f:Founding {on: c.founded})<-[:FOUNDED]-(c) \n\
         DERIVE founding",
    )
    .await?;
    tx.commit().await?;
    let check = session
        .query("MATCH (f:Founding) RETURN f.on = date('0300-01-01') AS same")
        .await?;
    assert!(check.rows()[0].get::<bool>("same")?);
    let check = session
        .query("MATCH (x:Country) RETURN x.name AS name, x.size AS size ORDER BY size")
        .await?;
    let rows = check.rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<String>("name")?, "France");
    assert_eq!(rows[0].get::<i64>("size")?, 2);
    Ok(())
}

// ── Group 6: each clause writes through its own head ─────────────────────

/// `a1 -E(5)-> b1` and `a2 -F(7)-> b2`.
const TWO_EDGES: &str = "CREATE (:A {n: 'a1'})-[:E {w: 5}]->(:B {n: 'b1'}), \
     (:A {n: 'a2'})-[:F {w: 7}]->(:B {n: 'b2'})";

/// The relationships a program added to [`TWO_EDGES`].
const ADDED: &str = "MATCH (x)-[r]->(y) WHERE NOT type(r) IN ['E', 'F'] \
     RETURN type(r) AS t, x.n AS x, y.n AS y";

/// The ways a DERIVE command writes.
#[derive(Debug, Clone, Copy)]
enum Route {
    /// `tx.locy`, then a commit.
    Transaction,
    /// `session.locy`, then `tx.apply` and a commit.
    Applied,
    /// In the body of an `ASSUME`, read back there.
    Assumed,
}

const ROUTES: [Route; 3] = [Route::Transaction, Route::Applied, Route::Assumed];

/// What DERIVE commands wrote.
#[derive(Debug)]
struct Written {
    /// The sum of the commands' `affected`.
    affected: usize,
    /// `TYPE source->target` per added relationship, sorted; `?` for an
    /// endpoint without a name.
    edges: Vec<String>,
    /// How many nodes the graph has after the commit; not read in an
    /// `ASSUME`.
    nodes: Option<i64>,
}

async fn seeded(setup: &str) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(setup).await?;
    tx.commit().await?;
    Ok(db)
}

fn affected(results: &[CommandResult]) -> usize {
    results
        .iter()
        .map(|result| match result {
            CommandResult::Derive { affected } => *affected,
            _ => 0,
        })
        .sum()
}

fn edge_line<'a>(cell: impl Fn(&str) -> Option<&'a Value>) -> String {
    let name = |column: &str| match cell(column) {
        Some(Value::String(s)) => s.clone(),
        _ => "?".to_string(),
    };
    format!("{} {}->{}", name("t"), name("x"), name("y"))
}

async fn added_edges(db: &Uni) -> Result<Vec<String>> {
    let result = db.session().query(ADDED).await?;
    let mut edges: Vec<String> = result
        .rows()
        .iter()
        .map(|row| edge_line(|column| row.value(column)))
        .collect();
    edges.sort();
    Ok(edges)
}

async fn node_count(db: &Uni) -> Result<i64> {
    let result = db.session().query("MATCH (n) RETURN count(n) AS c").await?;
    Ok(result.rows()[0].get::<i64>("c")?)
}

/// Runs `rules` and the DERIVE `commands` on a fresh [`TWO_EDGES`] graph.
async fn derive_by(route: Route, rules: &str, commands: &str) -> Result<Written> {
    let db = seeded(TWO_EDGES).await?;
    let session = db.session();
    let affected = match route {
        Route::Transaction => {
            let tx = session.tx().await?;
            let result = tx.locy(&format!("{rules}{commands}")).await?;
            tx.commit().await?;
            affected(&result.command_results)
        }
        Route::Applied => {
            let result = session.locy(&format!("{rules}{commands}")).await?;
            let tx = session.tx().await?;
            if let Some(derived) = result.derived_fact_set.clone() {
                tx.apply(derived).await?;
            }
            tx.commit().await?;
            affected(&result.command_results)
        }
        Route::Assumed => {
            let result = session
                .locy(&format!(
                    "{rules}ASSUME {{ CREATE (:Q) }} THEN {{ {commands}\n{ADDED} }}"
                ))
                .await?;
            let [CommandResult::Assume { results, .. }] = result.command_results.as_slice() else {
                panic!("expected one ASSUME result: {:?}", result.command_results);
            };
            let Some(CommandResult::Cypher(rows)) = results.last() else {
                panic!("expected the body's Cypher rows last: {results:?}");
            };
            let mut edges: Vec<String> = rows
                .iter()
                .map(|row| edge_line(|column| row.get(column)))
                .collect();
            edges.sort();
            return Ok(Written {
                affected: affected(results),
                edges,
                nodes: None,
            });
        }
    };
    Ok(Written {
        affected,
        edges: added_edges(&db).await?,
        nodes: Some(node_count(&db).await?),
    })
}

/// Fails unless `commands` write exactly `edges`, one each, on every route.
async fn expect_edges(what: &str, rules: &str, commands: &str, edges: &[&str]) -> Vec<String> {
    let mut failures = Vec::new();
    for route in ROUTES {
        match derive_by(route, rules, commands).await {
            Ok(written)
                if written.edges == edges
                    && written.affected == edges.len()
                    && written.nodes.is_none_or(|nodes| nodes == 4) => {}
            Ok(written) => failures.push(format!(
                "{what} ({route:?}): expected {edges:?} between 4 nodes, got {written:?}"
            )),
            Err(e) => failures.push(format!("{what} ({route:?}): {e:#}")),
        }
    }
    failures
}

fn assert_none(failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A rule's clauses each derive from their own rows, whether or not the
/// clauses name their variables alike.
///
/// Every head was applied to the rows of every clause: with equal names each
/// row was written once per head, and with different names a head whose
/// variables a row lacks created blank nodes.
#[tokio::test]
async fn each_clause_writes_through_its_own_head() -> Result<()> {
    let mut failures = expect_edges(
        "the same variables",
        "CREATE RULE r AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n\
         CREATE RULE r AS MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(b)\n",
        "DERIVE r",
        &["X a1->b1", "Y a2->b2"],
    )
    .await;
    failures.extend(
        expect_edges(
            "different variables",
            "CREATE RULE r AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n\
             CREATE RULE r AS MATCH (c:A)-[:F]->(d:B) DERIVE (c)-[:Y]->(d)\n",
            "DERIVE r",
            &["X a1->b1", "Y a2->b2"],
        )
        .await,
    );
    assert_none(&failures);
    Ok(())
}

/// Two clauses, and the edges they derive from [`TWO_EDGES`].
const CLAUSE_PAIRS: &[(&str, [&str; 2], &[&str])] = &[
    (
        "different heads",
        [
            "MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)",
            "MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(b)",
        ],
        &["X a1->b1", "Y a2->b2"],
    ),
    (
        "the same head",
        [
            "MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)",
            "MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:X]->(b)",
        ],
        &["X a1->b1", "X a2->b2"],
    ),
    (
        "MERGE beside a pattern",
        [
            "MATCH (a:A)-[:E]->(b:B) DERIVE MERGE a, b",
            "MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(b)",
        ],
        &["MERGED_WITH a1->b1", "Y a2->b2"],
    ),
    (
        "two patterns beside one",
        [
            "MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b), (b)-[:Z]->(a)",
            "MATCH (a:A)-[:F]->(b:B) DERIVE (b)<-[:Y]-(a)",
        ],
        &["X a1->b1", "Y a2->b2", "Z b1->a1"],
    ),
];

/// One rule of two clauses derives what two rules of one clause each do: the
/// rule is the union of its clauses.
#[tokio::test]
async fn a_rule_of_two_clauses_derives_what_two_rules_do() -> Result<()> {
    let mut failures = Vec::new();
    for (what, [first, second], edges) in CLAUSE_PAIRS {
        failures.extend(
            expect_edges(
                what,
                &format!("CREATE RULE r AS {first}\nCREATE RULE r AS {second}\n"),
                "DERIVE r",
                edges,
            )
            .await,
        );
    }
    assert_none(&failures);
    Ok(())
}

/// The control of the test above: the two rules.
#[tokio::test]
async fn two_rules_of_one_clause_derive_their_own_edges() -> Result<()> {
    let mut failures = Vec::new();
    for (what, [first, second], edges) in CLAUSE_PAIRS {
        failures.extend(
            expect_edges(
                what,
                &format!("CREATE RULE r1 AS {first}\nCREATE RULE r2 AS {second}\n"),
                "DERIVE r1\nDERIVE r2",
                edges,
            )
            .await,
        );
    }
    assert_none(&failures);
    Ok(())
}

/// The command's WHERE filters each clause's own rows: a clause that does
/// not bind the variable has nothing equal to the value.
#[tokio::test]
async fn a_derive_condition_filters_each_clause() -> Result<()> {
    assert_none(
        &expect_edges(
            "WHERE over the first clause's variable",
            "CREATE RULE r AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n\
             CREATE RULE r AS MATCH (c:A)-[:F]->(d:B) DERIVE (c)-[:Y]->(d)\n",
            "DERIVE r WHERE a.n = 'a1'",
            &["X a1->b1"],
        )
        .await,
    );
    Ok(())
}

/// A YIELD clause of the rule writes nothing.
#[tokio::test]
async fn a_yield_clause_is_not_written_through_a_derive_head() -> Result<()> {
    assert_none(
        &expect_edges(
            "a YIELD clause beside a DERIVE clause",
            "CREATE RULE r AS MATCH (a:A)-[:E]->(b:B) YIELD KEY a, KEY b\n\
             CREATE RULE r AS MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(b)\n",
            "DERIVE r",
            &["Y a2->b2"],
        )
        .await,
    );
    Ok(())
}

// ── Group 7: heads DERIVE cannot honor are refused ──────────────────────

/// Rules named `r` that DERIVE refuses, each with what the error names.
///
/// A FOLD, REQUIRE, BEST BY or a PRIORITY that differs between clauses needs a
/// key, which a DERIVE head does not declare, and an endpoint nothing binds to a node is no endpoint. They
/// were ignored, so rows the conditions discard were written, and an endpoint
/// became a new blank node.
const REFUSED: &[(&str, &str, &str)] = &[
    (
        "FOLD",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) FOLD c = SUM(e.w) DERIVE (a)-[:X]->(b)\n",
        "FOLD",
    ),
    (
        "REQUIRE",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) FOLD c = SUM(e.w) REQUIRE c > 100 \
         DERIVE (a)-[:X]->(b)\n",
        "REQUIRE",
    ),
    (
        "WHERE after the FOLD",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) FOLD c = SUM(e.w) WHERE c > 100 \
         DERIVE (a)-[:X]->(b)\n",
        "WHERE",
    ),
    (
        "BEST BY",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) BEST BY e.w DESC DERIVE (a)-[:X]->(b)\n",
        "BEST BY",
    ),
    (
        "PRIORITY",
        "CREATE RULE r PRIORITY 1 AS MATCH (a:A)-[]->(b:B) DERIVE (a)-[:LOW]->(b)\n\
         CREATE RULE r PRIORITY 2 AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:HIGH]->(b)\n",
        "PRIORITY",
    ),
    (
        "a target nothing binds",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE (a)-[:X]->(q)\n",
        "'q'",
    ),
    (
        "a source nothing binds",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE (q)-[:X]->(b)\n",
        "'q'",
    ),
    (
        "a target bound to a relationship",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE (a)-[:X]->(e)\n",
        "'e'",
    ),
    (
        "a MERGE with a variable nothing binds",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE MERGE a, q\n",
        "'q'",
    ),
    (
        "a NEW node of one pattern named in another",
        "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE (a)-[:X]->(NEW z:Z), (z)-[:Y]->(b)\n",
        "'z'",
    ),
    (
        "a second clause with a target nothing binds",
        "CREATE RULE r AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n\
         CREATE RULE r AS MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(q)\n",
        "'q'",
    ),
];

/// One PRIORITY for all clauses, or a single clause with one, chooses nothing:
/// the rule derives as it does without.
#[tokio::test]
async fn derive_accepts_a_priority_that_chooses_nothing() -> Result<()> {
    let mut failures = expect_edges(
        "a single clause",
        "CREATE RULE r PRIORITY 1 AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n",
        "DERIVE r",
        &["X a1->b1"],
    )
    .await;
    failures.extend(
        expect_edges(
            "two clauses of one priority",
            "CREATE RULE r PRIORITY 2 AS MATCH (a:A)-[:E]->(b:B) DERIVE (a)-[:X]->(b)\n\
             CREATE RULE r PRIORITY 2 AS MATCH (a:A)-[:F]->(b:B) DERIVE (a)-[:Y]->(b)\n",
            "DERIVE r",
            &["X a1->b1", "Y a2->b2"],
        )
        .await,
    );
    assert_none(&failures);
    Ok(())
}

/// DERIVE refuses these rules before it writes: the transaction it ran in
/// stays usable, and holds nothing of it.
#[tokio::test]
async fn derive_refuses_a_head_it_cannot_honor() -> Result<()> {
    let mut failures = Vec::new();
    for (what, rules, named) in REFUSED {
        let db = seeded(TWO_EDGES).await?;
        let session = db.session();
        let tx = session.tx().await?;
        let runs = [
            ("tx", tx.locy(&format!("{rules}DERIVE r")).await),
            ("session", session.locy(&format!("{rules}DERIVE r")).await),
            (
                "ASSUME",
                session
                    .locy(&format!(
                        "{rules}ASSUME {{ CREATE (:Q) }} THEN {{ DERIVE r }}"
                    ))
                    .await,
            ),
        ];
        for (route, run) in runs {
            match run {
                Err(e) if e.to_string().contains(named) => {}
                Err(e) => failures.push(format!("{what} ({route}): {named} is not in: {e}")),
                Ok(result) => failures.push(format!(
                    "{what} ({route}): not refused: {:?}",
                    result.command_results
                )),
            }
        }
        if let Err(e) = tx.commit().await {
            failures.push(format!("{what}: the transaction cannot commit: {e}"));
        }
        let (edges, nodes) = (added_edges(&db).await?, node_count(&db).await?);
        if !edges.is_empty() || nodes != 4 {
            failures.push(format!("{what}: wrote {edges:?}, {nodes} nodes"));
        }
    }
    assert_none(&failures);
    Ok(())
}

/// The refusal does not depend on the data: a rule that matches nothing is
/// refused too.
#[tokio::test]
async fn derive_refuses_before_it_reads_a_row() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut failures = Vec::new();
    for (what, rules, named) in REFUSED {
        match db.session().locy(&format!("{rules}DERIVE r")).await {
            Err(e) if e.to_string().contains(named) => {}
            Err(e) => failures.push(format!("{what}: {named} is not in: {e}")),
            Ok(_) => failures.push(format!("{what}: not refused")),
        }
    }
    assert_none(&failures);
    Ok(())
}

/// The way to derive from an aggregate: a YIELD rule holds the FOLD and the
/// REQUIRE, and the DERIVE rule refers to it.
#[tokio::test]
async fn derive_from_a_rule_that_folds() -> Result<()> {
    assert_none(
        &expect_edges(
            "REQUIRE in the referenced rule",
            "CREATE RULE big AS MATCH (a:A)-[e]->(b:B) FOLD c = SUM(e.w) REQUIRE c > 6 \
             YIELD KEY a, KEY b, c\n\
             CREATE RULE r AS MATCH (a:A) WHERE a IS big TO b DERIVE (a)-[:X]->(b)\n",
            "DERIVE r",
            &["X a2->b2"],
        )
        .await,
    );
    Ok(())
}

// ── Group 8: a derived relationship's properties ─────────────────────────

/// Runs `program`, whose rule derives one `X`, in a transaction and through
/// `tx.apply`, and returns the relationship's properties each time.
async fn derived_properties(
    setup: &str,
    program: &str,
    params: &[(&str, Value)],
) -> Result<Vec<(&'static str, Value)>> {
    let mut found = Vec::new();
    for in_tx in [true, false] {
        let db = seeded(setup).await?;
        let session = db.session();
        let tx = session.tx().await?;
        if in_tx {
            tx.locy_with(program)
                .params(params.iter().cloned())
                .run()
                .await?;
        } else {
            let derived = session
                .locy_with(program)
                .params(params.iter().cloned())
                .run()
                .await?
                .derived_fact_set
                .clone()
                .expect("a session's DERIVE collects its facts");
            tx.apply(derived).await?;
        }
        tx.commit().await?;
        let result = session
            .query("MATCH ()-[r:X]->() RETURN properties(r) AS p")
            .await?;
        assert_eq!(result.rows().len(), 1, "one X: {program}");
        found.push((
            if in_tx { "tx" } else { "apply" },
            result.rows()[0].value("p").cloned().unwrap_or(Value::Null),
        ));
    }
    Ok(found)
}

/// A derived relationship's property map reads the row, as a NEW node's does.
///
/// The map was put into the CREATE unevaluated, which binds the two endpoints
/// only: a relationship, a third node, an ALONG or referenced value and a
/// parameter were "not defined" there.
#[tokio::test]
async fn a_derived_edge_takes_values_from_its_row() -> Result<()> {
    const SETUP: &str = "CREATE (:A {n: 'a1'})-[:E {w: 5, d: date('0300-01-01'), l: [1, 2, 3]}]->\
         (:B {n: 'b1'}), (:A {n: 'a2'})";
    /// `date('0300-01-01')`, in days before 1970-01-01.
    const DAY: i32 = -609_955;
    let w = |value: Value| Value::Map(HashMap::from([("w".to_string(), value)]));
    let on = |rule: &str| format!("CREATE RULE r AS {rule}\nDERIVE r");
    let cases = [
        // Read before the fix too: an endpoint's property.
        (
            "an endpoint's property",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: a.n}]->(b)"),
            Value::from("a1"),
        ),
        (
            "the relationship's property",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.w}]->(b)"),
            Value::Int(5),
        ),
        (
            "a null beside a value",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.w, v: e.nope}]->(b)"),
            Value::Int(5),
        ),
        (
            "a third node's property",
            on("MATCH (a:A)-[e:E]->(b:B), (c:A {n: 'a2'}) DERIVE (a)-[:X {w: c.n}]->(b)"),
            Value::from("a2"),
        ),
        (
            "a function of the relationship",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: type(e)}]->(b)"),
            Value::from("E"),
        ),
        (
            "an ALONG value",
            on("MATCH (a:A)-[e:E]->(b:B) ALONG c = e.w DERIVE (a)-[:X {w: c}]->(b)"),
            Value::Int(5),
        ),
        (
            "a referenced rule's value",
            format!(
                "CREATE RULE s AS MATCH (a:A)-[e:E]->(b:B) YIELD KEY a, e.w AS w\n{}",
                on("MATCH (a:A) WHERE a IS s TO v DERIVE (a)-[:X {w: v}]->(a)")
            ),
            Value::Int(5),
        ),
        (
            "a property of a node that is no endpoint, beside a NEW one",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: b.n}]->(NEW z:Z {n: 'z'})"),
            Value::from("b1"),
        ),
        (
            "a parameter",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: $p}]->(b)"),
            Value::Int(3),
        ),
        (
            "a date",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.d}]->(b)"),
            Value::Temporal(TemporalValue::Date {
                days_since_epoch: DAY,
            }),
        ),
        (
            "a list",
            on("MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.l}]->(b)"),
            Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
        ),
    ];
    let mut failures = Vec::new();
    for (what, program, value) in cases {
        let expected = w(value);
        match derived_properties(SETUP, &program, &[("p", Value::Int(3))]).await {
            Ok(found) => failures.extend(
                found
                    .iter()
                    .filter(|(_, properties)| *properties != expected)
                    .map(|(route, properties)| {
                        format!("{what} ({route}): expected {expected:?}, got {properties:?}")
                    }),
            ),
            Err(e) => failures.push(format!("{what}: {e:#}")),
        }
    }
    assert_none(&failures);
    Ok(())
}

/// Facts that differ in their values are each written with their own, one
/// without a value included.
#[tokio::test]
async fn derived_edges_each_take_their_own_value() -> Result<()> {
    let db = seeded(
        "CREATE (:A {n: 'a1'})-[:E {w: 1}]->(:B), (:A {n: 'a2'})-[:E {w: 2}]->(:B), \
         (:A {n: 'a3'})-[:E]->(:B)",
    )
    .await?;
    let tx = db.session().tx().await?;
    let result = tx
        .locy(
            "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.w}]->(b)\n\
             DERIVE r",
        )
        .await?;
    assert_eq!(affected(&result.command_results), 3);
    tx.commit().await?;
    let rows = db
        .session()
        .query("MATCH (a:A)-[r:X]->(:B) RETURN a.n AS n, r.w AS w ORDER BY n")
        .await?;
    let found: Vec<(Option<&Value>, Option<&Value>)> = rows
        .rows()
        .iter()
        .map(|row| (row.value("n"), row.value("w")))
        .collect();
    let [a1, a2, a3] = ["a1", "a2", "a3"].map(Value::from);
    assert_eq!(
        found,
        [
            (Some(&a1), Some(&Value::Int(1))),
            (Some(&a2), Some(&Value::Int(2))),
            (Some(&a3), Some(&Value::Null)),
        ]
    );
    Ok(())
}

/// A session reports the relationship with the values it will store.
#[tokio::test]
async fn a_collected_edge_shows_its_values() -> Result<()> {
    let db = seeded(TWO_EDGES).await?;
    let result = db
        .session()
        .locy(
            "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: e.w}]->(b)\n\
             DERIVE r",
        )
        .await?;
    let derived = result.derived_fact_set.as_ref().expect("collected facts");
    assert_eq!(derived.edges.len(), 1);
    assert_eq!(
        derived.edges[0].edge_properties,
        HashMap::from([("w".to_string(), Value::Int(5))])
    );
    let tx = db.session().tx().await?;
    tx.apply(derived.clone()).await?;
    tx.commit().await?;
    let stored = db
        .session()
        .query("MATCH ()-[r:X]->() RETURN r.w AS w")
        .await?;
    assert_eq!(stored.rows().len(), 1);
    assert_eq!(stored.rows()[0].get::<i64>("w")?, 5);
    Ok(())
}

/// A declared vector property is derived as a vector.
#[tokio::test]
async fn a_derived_edge_takes_a_declared_vector() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("A")
        .property("n", DataType::String)
        .label("B")
        .property("n", DataType::String)
        .edge_type("E", &["A"], &["B"])
        .property("v", DataType::Vector { dimensions: 3 })
        .edge_type("X", &["A"], &["B"])
        .property("v", DataType::Vector { dimensions: 3 })
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:A {n: 'a1'})-[:E {v: [1.0, 2.0, 3.0]}]->(:B {n: 'b1'})")
        .await?;
    tx.locy(
        "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {v: e.v}]->(b)\n\
         DERIVE r",
    )
    .await?;
    tx.commit().await?;
    let rows = db
        .session()
        .query("MATCH ()-[r:X]->() RETURN r.v AS v")
        .await?;
    assert_eq!(rows.rows().len(), 1);
    assert_eq!(
        rows.rows()[0].value("v"),
        Some(&Value::Vector(vec![1.0, 2.0, 3.0]))
    );
    Ok(())
}
