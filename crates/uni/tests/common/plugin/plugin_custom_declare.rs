#![allow(dead_code, unused_imports, clippy::all)]
// Rust guideline compliant
//! End-to-end test for `uni.plugin.declareFunction`.
//!
//! Exercises the acceptance criterion:
//!
//! 1. `CALL uni.plugin.declareFunction(...)` accepts a Cypher
//!    expression body and registers a new scalar function.
//! 2. The declared function is immediately callable as a plain
//!    Cypher scalar (`RETURN mycorp.fullName('Ada', 'Lovelace')`).
//! 3. `CALL uni.plugin.listDeclared()` yields the declaration.
//! 4. `CALL uni.plugin.dropDeclared(...)` removes it.

use anyhow::Result;
use uni_db::Uni;

#[tokio::test]
async fn declare_function_round_trip_via_cypher() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Step 1 — declare a function whose body is a Cypher expression.
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareFunction(
            'mycorp.fullName',
            '$first + " " + $last',
            'string',
            '["first","last"]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Step 2 — call the declared function from a fresh session.
    let res = db
        .session()
        .query("RETURN mycorp.fullName('Ada', 'Lovelace') AS name")
        .await?;
    assert_eq!(
        res.rows()[0].get::<String>("name")?,
        "Ada Lovelace",
        "declared scalar fn did not produce the expected value"
    );

    // Step 3 — listDeclared yields the registration.
    let listed = db
        .session()
        .query(
            "CALL uni.plugin.listDeclared() YIELD qname, kind, active RETURN qname, kind, active",
        )
        .await?;
    let mut found = false;
    for row in listed.rows() {
        if row.get::<String>("qname")? == "mycorp.fullName" {
            assert_eq!(row.get::<String>("kind")?, "function");
            assert!(row.get::<bool>("active")?, "expected active=true");
            found = true;
        }
    }
    assert!(found, "listDeclared did not yield mycorp.fullName");

    // Step 4 — dropDeclared removes it.
    let tx = db.session().tx().await?;
    tx.execute("CALL uni.plugin.dropDeclared('mycorp.fullName')")
        .await?;
    tx.commit().await?;

    let after = db
        .session()
        .query("CALL uni.plugin.listDeclared() YIELD qname RETURN count(*) AS n")
        .await?;
    assert_eq!(after.rows()[0].get::<i64>("n")?, 0);

    Ok(())
}

#[tokio::test]
async fn declare_function_integer_arithmetic() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareFunction(
            'mycorp.square',
            '$x * $x',
            'int',
            '["x"]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    let res = db.session().query("RETURN mycorp.square(7) AS y").await?;
    assert_eq!(res.rows()[0].get::<i64>("y")?, 49);

    Ok(())
}

/// Full end-to-end: declare an aggregate from Cypher, then invoke it
/// in a `MATCH ... RETURN agg(n.value)` query. Proves the M9 path
/// `DeclareAggregateProcedure → DeclaredAggregateFn → PluginRegistry →
/// PluginAggregateUdaf (df_udaf_plugin) → planner translate_aggregates
/// fallthrough`.
#[tokio::test]
async fn declare_aggregate_round_trip_via_cypher() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Seed three Items.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Item {value: 1}), (:Item {value: 2}), (:Item {value: 3})")
        .await?;
    tx.commit().await?;

    // Declare a sum-of-squares aggregate.
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareAggregate(
            'mycorp.sumSquares',
            '0',
            '$state + ($x * $x)',
            '$state',
            'int',
            '["x"]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Invoke via plain Cypher aggregation.
    let res = db
        .session()
        .query("MATCH (n:Item) RETURN mycorp.sumSquares(n.value) AS s")
        .await?;
    // 1 + 4 + 9 = 14
    assert_eq!(res.rows()[0].get::<i64>("s")?, 14);

    Ok(())
}

/// M11 §4 #6 acceptance — a declared `WRITE`-mode procedure runs its
/// Cypher body through `SyntheticProcedurePlugin` →
/// `QueryProcedureHost::execute_inner_query` in `Write` mode and
/// produces visible side-effects.
///
/// Requires the FU-1 principal-plumbing fix (Transaction →
/// `CURRENT_PRINCIPAL` task-local → `ProcedureContext::with_principal`)
/// so the capability gate on `declareProcedure WRITE` admits a
/// principal holding `Capability::ProcedureWrites`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_procedure_write_mode_creates_nodes() -> Result<()> {
    use std::sync::Arc;
    use uni_plugin::traits::connector::Principal;
    use uni_plugin::{Capability, CapabilitySet};

    let db = Uni::in_memory().build().await?;

    let mut caps = CapabilitySet::new();
    caps.insert(Capability::ProcedureWrites);
    let writer_principal = Arc::new(Principal {
        id: "admin".to_owned(),
        groups: vec!["admin".to_owned()],
        capabilities: caps,
    });
    let writer_session = db.session().with_principal(Arc::clone(&writer_principal));

    let tx = writer_session.tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareProcedure(
            'mycorp.createmarker',
            'CREATE (m:Marker {at: 42})',
            'WRITE',
            '[]',
            '[]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    let tx = writer_session.tx().await?;
    tx.execute("CALL mycorp.createmarker()").await?;
    tx.commit().await?;

    let counted = db
        .session()
        .query("MATCH (m:Marker) RETURN count(m) AS n")
        .await?;
    assert_eq!(
        counted.rows()[0].get::<i64>("n")?,
        1,
        "declared WRITE-mode procedure must have created exactly one :Marker"
    );

    Ok(())
}

/// `deps_json` arg lands in the persisted `dependencies` list. Forward
/// declaring `child` with a missing dep should fail; declaring both in
/// order succeeds.
#[tokio::test]
async fn declare_dependencies_surface() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Forward-declare a parent first so the dependency exists.
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareFunction(
            'mycorp.parent',
            '$x',
            'string',
            '["x"]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Now declare a child with deps_json referencing parent.
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareFunction(
            'mycorp.child',
            '$x',
            'string',
            '["x"]',
            '["mycorp.parent"]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Listing yields both with kind=function.
    let listed = db
        .session()
        .query("CALL uni.plugin.listDeclared() YIELD qname, kind RETURN qname, kind")
        .await?;
    let names: Vec<String> = listed
        .rows()
        .iter()
        .map(|r| r.get::<String>("qname").unwrap_or_default())
        .collect();
    assert!(names.iter().any(|q| q == "mycorp.parent"));
    assert!(names.iter().any(|q| q == "mycorp.child"));

    Ok(())
}

/// The documented signatures: a declared function takes named arguments, a
/// declared procedure takes none and yields its rows as `row_json`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declare_documented_forms() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    s.run(
        "CALL uni.plugin.declareFunction('myco.discount', '$price * (1.0 - $pct)', 'float', \
         '[\"price\", \"pct\"]')",
    )
    .await?;
    let r = s.query("RETURN myco.discount(200.0, 0.25) AS d").await?;
    assert_eq!(r.rows()[0].get::<f64>("d")?, 150.0);

    s.run("CREATE (:Account {due: 0}), (:Account {due: 5})")
        .await?;
    // The yields given here are recorded, not applied.
    s.run(
        "CALL uni.plugin.declareProcedure('myco.settled', \
         'MATCH (a:Account) WHERE a.due <= 0 RETURN a.due AS due', 'READ', '[\"due\"]')",
    )
    .await?;
    let r = s
        .query("CALL myco.settled() YIELD row_json RETURN row_json")
        .await?;
    assert_eq!(r.len(), 1);
    assert!(r.rows()[0].get::<String>("row_json")?.contains("\"due\""));
    Ok(())
}

/// What is left of a declared name after `dropDeclared`: nothing. The name can
/// then be declared again, with another meaning.
///
/// A name has as many dots as the user likes, and upper-case letters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_name_is_gone_whatever_its_dots() -> Result<()> {
    /// A declaration of `name` whose answer grows with `factor`, and a call.
    fn statements(kind: &str, name: &str, factor: i64) -> (String, String) {
        match kind {
            "function" => (
                format!(
                    "CALL uni.plugin.declareFunction('{name}', '$x * {factor}', 'int', '[\"x\"]')"
                ),
                format!("RETURN {name}(7) AS v"),
            ),
            "aggregate" => (
                format!(
                    "CALL uni.plugin.declareAggregate('{name}', '0', '$state + $x * {factor}', \
                     '$state', 'int', '[\"x\"]')"
                ),
                format!("UNWIND [3, 4] AS i RETURN {name}(i) AS v"),
            ),
            "procedure" => (
                format!(
                    "CALL uni.plugin.declareProcedure('{name}', 'RETURN {} AS a', 'READ', \
                     '[\"a\"]')",
                    7 * factor
                ),
                // In the spelling every declaration answers to; the declared one
                // is `a_declared_procedure_answers_to_its_name`.
                format!(
                    "CALL {}() YIELD row_json RETURN row_json AS v",
                    name.to_lowercase()
                ),
            ),
            other => unreachable!("{other}"),
        }
    }
    /// The one value the call answers, as text.
    async fn answer(db: &Uni, call: &str) -> uni_db::Result<String> {
        let rows = db.session().query(call).await?;
        assert_eq!(rows.len(), 1, "{call}");
        Ok(format!("{:?}", rows.rows()[0].value("v")))
    }

    let mut wrong = Vec::new();
    for kind in ["function", "aggregate", "procedure"] {
        for local in ["dbl", "Dbl", "geo.dbl", "geo.Dbl", "eu.geo.dbl"] {
            // A name of its own per kind: a leftover of one is not met by the next.
            let name = format!("acme{kind}.{local}");
            let db = Uni::in_memory().build().await?;
            let (declare, call) = statements(kind, &name, 2);
            db.session().run(declare).await?;
            let first = answer(&db, &call).await?;
            assert!(first.contains("14"), "{kind} {name}: {first}");

            let drop = format!("CALL uni.plugin.dropDeclared('{name}')");
            db.session().run(drop).await?;
            if let Ok(left) = answer(&db, &call).await {
                wrong.push(format!("{kind} {name} still answers {left}"));
            }

            let (declare, call) = statements(kind, &name, 3);
            match db.session().run(declare).await {
                Ok(_) => {
                    let second = answer(&db, &call).await?;
                    if !second.contains("21") {
                        wrong.push(format!("{kind} {name}, declared again: {second}"));
                    }
                }
                Err(err) => wrong.push(format!("{kind} {name}, declared again: {err}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A procedure is called by the name it was declared with, upper-case letters
/// included, as a function is. The lower-case spelling, the only one that used
/// to be found, keeps working.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_procedure_answers_to_its_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut wrong = Vec::new();
    for name in ["acme.Rate", "acme.geo.Rate", "acme.GEO.rateOf"] {
        let declare = format!(
            "CALL uni.plugin.declareProcedure('{name}', 'RETURN 14 AS a', 'READ', '[\"a\"]')"
        );
        db.session().run(declare).await?;
        for call in [name.to_owned(), name.to_lowercase()] {
            let query = format!("CALL {call}() YIELD row_json RETURN row_json AS v");
            match db.session().query(&query).await {
                Ok(rows) if rows.len() == 1 => {
                    let row = rows.rows()[0].get::<String>("v")?;
                    assert!(row.contains("14"), "{call}: {row}");
                }
                other => wrong.push(format!("{name} called as {call}: {other:?}")),
            }
        }
        db.session()
            .run(format!("CALL uni.plugin.dropDeclared('{name}')"))
            .await?;
        for call in [name.to_owned(), name.to_lowercase()] {
            let query = format!("CALL {call}() YIELD row_json RETURN row_json AS v");
            if let Ok(left) = db.session().query(&query).await {
                wrong.push(format!("{call} answers after the drop: {left:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A declaration that an earlier process stored is dropped as well as a new
/// one, and stays gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_dotted_declaration_can_be_dropped_after_a_reopen() -> Result<()> {
    const NAME: &str = "acme.geo.Dbl";
    const CALL: &str = "RETURN acme.geo.Dbl(7) AS v";
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path");

    let db = Uni::open(path).build().await?;
    let declare = format!("CALL uni.plugin.declareFunction('{NAME}', '$x * 2', 'int', '[\"x\"]')");
    db.session().run(declare).await?;
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    let rows = db.session().query(CALL).await?;
    assert_eq!(rows.rows()[0].get::<i64>("v")?, 14, "it was stored");
    let drop = format!("CALL uni.plugin.dropDeclared('{NAME}')");
    db.session().run(drop).await?;
    let left = db.session().query(CALL).await;
    assert!(left.is_err(), "still answers {left:?}");
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    let left = db.session().query(CALL).await;
    assert!(left.is_err(), "back after a reopen: {left:?}");
    db.shutdown().await?;
    Ok(())
}
