// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement runs the same way whichever entry point it came through.
//!
//! Each route planned and ran statements on its own, and each lost another
//! part: `Transaction::apply` and the Cypher commands of a Locy program read
//! rows committed after the transaction's snapshot and ran without the
//! program's limits, `tx.locy` did not know its session's rules, a cursor read
//! the clock when it was first polled, and a session program refused `SHOW`
//! and `EXPLAIN`.

// Rust guideline compliant

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{Result, anyhow};
use arrow_schema::DataType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_common::statement_limits;
use uni_db::{QueryWarning, Transaction, Uni, UniError, Value};
use uni_locy::DerivedFactSet;
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

const COPY: &str = "MATCH (a:A) CREATE (:Copy {k: a.k})";
const COPIES: &str = "MATCH (c:Copy) RETURN count(c)";
const COUNT_A: &str = "MATCH (a:A) RETURN count(a)";
const RULE: &str = "CREATE RULE r AS MATCH (a:A) YIELD KEY a.k AS k";
const USE_RULE: &str = "QUERY r RETURN k";

async fn write(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

async fn scalar(tx: &Transaction, cypher: &str) -> Result<Value> {
    Ok(tx.query(cypher).await?.rows()[0].values()[0].clone())
}

/// What a session program that runs [`COPY`] leaves to apply.
async fn derived_copy(db: &Uni) -> Result<DerivedFactSet> {
    let result = db.session().locy(COPY).await?.into_inner();
    result
        .derived_fact_set
        .ok_or_else(|| anyhow!("the program derived nothing to apply"))
}

/// A transaction that has read one `A`, after which another session committed a
/// second one the transaction must not see.
async fn pinned_tx(db: &Uni) -> Result<Transaction> {
    let tx = db.session().tx().await?;
    assert_eq!(scalar(&tx, COUNT_A).await?, Value::Int(1));
    write(db, "CREATE (:A {k: 2})").await?;
    assert_eq!(scalar(&tx, COUNT_A).await?, Value::Int(1), "precondition");
    Ok(tx)
}

/// Every route of a transaction reads its snapshot, `COPY` through each.
#[tokio::test]
async fn every_route_of_a_transaction_reads_its_snapshot() -> Result<()> {
    let routes = [
        "execute",
        "query",
        "execute_with",
        "query_with",
        "profile",
        "cursor",
        "prepare",
        "locy",
        "locy_with",
        "prepare_locy",
        "locy, after a write",
        "apply",
    ];
    let mut wrong = Vec::new();
    for route in routes {
        let db = Uni::in_memory().build().await?;
        write(&db, "CREATE (:A {k: 1})").await?;
        let derived = derived_copy(&db).await?;
        let tx = pinned_tx(&db).await?;
        match route {
            "execute" => drop(tx.execute(COPY).await?),
            "query" => drop(tx.query(COPY).await?),
            "execute_with" => drop(tx.execute_with(COPY).run().await?),
            "query_with" => drop(tx.query_with(COPY).fetch_all().await?),
            "profile" => drop(tx.query_with(COPY).profile().await?),
            "cursor" => {
                let cursor = tx.query_with(COPY).cursor().await?;
                drop(cursor.collect_remaining().await?);
            }
            "prepare" => drop(tx.prepare(COPY).await?.execute(&[]).await?),
            "locy" => drop(tx.locy(COPY).await?),
            "locy_with" => drop(tx.locy_with(COPY).run().await?),
            "prepare_locy" => drop(tx.prepare_locy(COPY).await?.execute(&[]).await?),
            "locy, after a write" => {
                let program = format!("CREATE (:Other)\n{RULE}\n{COPY}");
                drop(tx.locy(&program).await?);
            }
            _ => drop(tx.apply_with(derived).allow_stale().run().await?),
        }
        let copies = scalar(&tx, COPIES).await?;
        if copies != Value::Int(1) {
            wrong.push(format!("{route}: {copies:?} copies"));
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "want one copy\n{}", wrong.join("\n"));
    Ok(())
}

/// A transaction's programs use the rules of its session and its own, however
/// they are run.
#[tokio::test]
async fn a_transactions_programs_use_its_rules() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let mut wrong = Vec::new();
    for registered_on in ["session", "transaction"] {
        let session = db.session();
        if registered_on == "session" {
            session.rules().register(RULE).await?;
        }
        let tx = session.tx().await?;
        if registered_on == "transaction" {
            tx.rules().register(RULE).await?;
        }
        let prepared = tx.prepare_locy(USE_RULE).await?;
        for (route, result) in [
            ("prepare_locy", prepared.execute(&[]).await),
            ("locy", tx.locy(USE_RULE).await),
            ("locy_with", tx.locy_with(USE_RULE).run().await),
        ] {
            let rows = result.map(|r| r.rows().map(Vec::len));
            if !matches!(rows, Ok(Some(1))) {
                wrong.push(format!("rule of the {registered_on}, {route}: {rows:?}"));
            }
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "want one row\n{}", wrong.join("\n"));
    Ok(())
}

/// A Cypher command is held to the memory limit of its program.
#[tokio::test]
async fn a_command_is_held_to_the_limits_of_its_program() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    // After a write, so the command runs as a statement of its own. The rule
    // keeps the clauses around it from being one statement.
    let program = format!("CREATE (:A {{k: 1}})\n{RULE}\nUNWIND range(1, 20000) AS i RETURN i");
    let session = db.session();
    session.locy_with(&program).run().await?;
    let limited = session
        .locy_with(&program)
        .max_memory(64 * 1024)
        .run()
        .await;
    assert!(
        matches!(limited, Err(UniError::MemoryLimitExceeded { .. })),
        "{:?}",
        limited.err()
    );
    Ok(())
}

/// A statement started when it was made, not when its cursor is first read.
#[tokio::test]
async fn a_cursor_has_the_clock_of_its_statement() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let query = "UNWIND range(1, 3) AS i RETURN datetime().epochMillis AS t, i";
    let cursor = session.query_with(query).cursor().await?;
    let opened = chrono::Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rows = cursor.collect_remaining().await?;
    assert_eq!(rows.len(), 3);
    for row in &rows {
        let read: i64 = row.get("t")?;
        assert!(read <= opened, "{read} is after {opened}");
    }
    Ok(())
}

/// `SHOW` and `EXPLAIN` run in a program as they do on their own, and leave
/// nothing to apply.
#[tokio::test]
async fn a_session_program_shows_and_explains() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let session = db.session();
    for command in ["SHOW DATABASE", "EXPLAIN MATCH (a:A) RETURN a.k AS k"] {
        let alone = session.query(command).await?;
        assert!(!alone.is_empty(), "precondition: {command}");
        let program = session.locy(command).await?.into_inner();
        assert_eq!(program.rows().map(Vec::len), Some(alone.len()), "{command}");
        assert!(
            program
                .derived_fact_set
                .is_none_or(|derived| derived.mutation_queries.is_empty()),
            "{command} changes nothing"
        );
    }
    Ok(())
}

/// What a program writes in a transaction takes the ids the transaction has
/// reserved, by whatever route.
#[tokio::test]
async fn a_program_uses_the_ids_its_transaction_reserved() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let derived = derived_copy(&db).await?;
    let tx = db.session().tx().await?;
    // Reserves a block of ids; another transaction then gets the next block.
    tx.execute("CREATE (:First)").await?;
    write(&db, "CREATE (:Elsewhere)").await?;

    tx.locy(&format!("CREATE (:Second)\n{RULE}\nCREATE (:Third)"))
        .await?;
    tx.prepare_locy("CREATE (:Fourth)")
        .await?
        .execute(&[])
        .await?;
    tx.apply_with(derived).allow_stale().run().await?;

    let mut ids = Vec::new();
    for label in ["First", "Second", "Third", "Fourth", "Copy"] {
        let id = scalar(&tx, &format!("MATCH (n:{label}) RETURN id(n)")).await?;
        ids.push(id.as_i64().ok_or_else(|| anyhow!("{label}: {id:?}"))?);
    }
    tx.rollback();
    let elsewhere = db
        .session()
        .query("MATCH (n:Elsewhere) RETURN id(n) AS id")
        .await?;
    let elsewhere: i64 = elsewhere.rows()[0].get("id")?;
    assert!(ids.is_sorted(), "{ids:?}");
    assert!(
        ids.iter().all(|id| *id < elsewhere),
        "{ids:?} should come before {elsewhere}, the first id of the next block"
    );
    Ok(())
}

/// How long the function `test.given` takes.
const SPENT: Duration = Duration::from_millis(50);

/// `test.given()`: records the time its statement was given, then takes some.
struct Given(Arc<Mutex<Vec<Duration>>>);

impl ScalarPluginFn for Given {
    fn signature(&self) -> &FnSignature {
        static SIGNATURE: OnceLock<FnSignature> = OnceLock::new();
        SIGNATURE.get_or_init(|| FnSignature {
            args: vec![],
            returns: ArgType::Primitive(DataType::Int64),
            volatility: Volatility::Volatile,
            null_handling: NullHandling::PropagateNulls,
        })
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        if let Some(limits) = statement_limits::current() {
            self.0.lock().unwrap().push(limits.timeout());
        }
        std::thread::sleep(SPENT);
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
    }
}

/// A Cypher command gets the time its program has left, not the program's
/// timeout again.
#[tokio::test]
async fn a_command_gets_the_time_its_program_has_left() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let given = Arc::new(Mutex::new(Vec::new()));
    let function = Given(Arc::clone(&given));
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut registrar = PluginRegistrar::new(PluginId::new("test"), &caps, db.plugin_registry());
    let signature = function.signature().clone();
    registrar.scalar_fn(QName::new("test", "given"), signature, Arc::new(function))?;
    registrar.commit_to_registry()?;

    let timeout = Duration::from_secs(60);
    let command = "CREATE (:A {k: test.given()})";
    let program = format!("{command}\n{RULE}\n{command}");
    let session = db.session();
    session.locy_with(&program).timeout(timeout).run().await?;

    let given = given.lock().unwrap();
    let (Some(first), Some(last)) = (given.first(), given.last()) else {
        return Err(anyhow!("the function ran outside of a statement"));
    };
    assert!(*first <= timeout, "{given:?}");
    assert!(*last + SPENT <= *first, "{given:?}");
    Ok(())
}

/// `PROFILE` returns the warnings and the timings of the statement it ran, as
/// running it does.
#[tokio::test]
async fn a_profile_has_warnings_and_timings() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema().label("Paper").apply().await?;
    write(&db, "CREATE (:Paper)").await?;
    let query = "MATCH (n:paper) RETURN n";
    let session = db.session();
    let plain = session.query(query).await?;
    assert!(
        matches!(plain.warnings(), [QueryWarning::NameInOtherCase { .. }]),
        "precondition: {:?}",
        plain.warnings()
    );
    let tx = db.session().tx().await?;
    for (route, (result, profile)) in [
        ("session", session.query_with(query).profile().await?),
        ("transaction", tx.query_with(query).profile().await?),
    ] {
        assert_eq!(result.warnings(), plain.warnings(), "{route}");
        let metrics = result.metrics();
        assert!(metrics.parse_time > Duration::ZERO, "{route}: {metrics:?}");
        assert!(metrics.plan_time > Duration::ZERO, "{route}: {metrics:?}");
        assert!(metrics.exec_time > Duration::ZERO, "{route}: {metrics:?}");
        let parts = metrics.parse_time + metrics.plan_time + metrics.exec_time;
        assert!(metrics.total_time >= parts, "{route}: {metrics:?}");
        let planned = metrics.plan_time.as_secs_f64() * 1000.0;
        assert!(
            (profile.logical_planning_ms - planned).abs() < 1e-6,
            "{route}: {} ms, not {planned}",
            profile.logical_planning_ms
        );
    }
    Ok(())
}

const LINK: &str = "CREATE RULE link AS MATCH (a:A)-[:R]->(b:B) DERIVE (a)-[:L]->(b)\nDERIVE link";

/// `apply` counts the changes whose nodes the transaction does not see, and
/// says so.
#[tokio::test]
async fn apply_reports_changes_that_match_nothing() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        "CREATE (:A {k: 1})-[:R]->(:B {k: 1}), (:A {k: 2})-[:R]->(:B {k: 2})",
    )
    .await?;
    let derive = || async {
        let result = db.session().locy(LINK).await?.into_inner();
        result
            .derived_fact_set
            .ok_or_else(|| anyhow!("the program derived nothing to apply"))
    };

    // Nothing changed since: every change finds its nodes.
    let derived = derive().await?;
    let tx = db.session().tx().await?;
    let applied = tx.apply(derived).await?;
    assert_eq!((applied.facts_applied, applied.facts_unmatched), (2, 0));
    assert!(applied.warnings.is_empty(), "{:?}", applied.warnings);
    tx.rollback();

    // One node was deleted since.
    let derived = derive().await?;
    write(&db, "MATCH (b:B {k: 2}) DETACH DELETE b").await?;
    let tx = db.session().tx().await?;
    let applied = tx.apply_with(derived).allow_stale().run().await?;
    assert_eq!((applied.facts_applied, applied.facts_unmatched), (1, 1));
    let said: Vec<String> = applied.warnings.iter().map(ToString::to_string).collect();
    assert!(
        matches!(&said[..], [one] if one.starts_with("1 of 2 derived changes matched nothing")),
        "{said:?}"
    );
    assert_eq!(
        scalar(&tx, "MATCH ()-[l:L]->() RETURN count(l)").await?,
        Value::Int(1)
    );
    tx.rollback();

    // Derived from a node committed after the transaction began.
    let tx = db.session().tx().await?;
    write(&db, "CREATE (:A {k: 3})-[:R]->(:B {k: 3})").await?;
    let applied = tx.apply_with(derive().await?).allow_stale().run().await?;
    assert_eq!((applied.facts_applied, applied.facts_unmatched), (1, 1));
    Ok(())
}

/// A change that found everything in place already did match.
#[tokio::test]
async fn apply_counts_a_merge_that_found_its_match() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let merge = "MATCH (a:A) MERGE (:Copy {k: a.k})";
    let result = db.session().locy(merge).await?.into_inner();
    let derived = result
        .derived_fact_set
        .ok_or_else(|| anyhow!("the program writes"))?;
    write(&db, merge).await?;
    let tx = db.session().tx().await?;
    let applied = tx.apply_with(derived.clone()).allow_stale().run().await?;
    assert_eq!((applied.facts_applied, applied.facts_unmatched), (1, 0));
    assert_eq!(scalar(&tx, COPIES).await?, Value::Int(1));
    tx.rollback();

    write(&db, "MATCH (a:A) DELETE a").await?;
    let tx = db.session().tx().await?;
    let applied = tx.apply_with(derived).allow_stale().run().await?;
    assert_eq!((applied.facts_applied, applied.facts_unmatched), (0, 1));
    Ok(())
}
