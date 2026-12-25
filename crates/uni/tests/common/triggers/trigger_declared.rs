#![allow(clippy::all)]
// Rust guideline compliant
//! WS-A end-to-end: `uni.plugin.declareTrigger` installs a REAL
//! `TriggerPlugin` that fires on the commit path (not a stealth
//! never-firing procedure).
//!
//! v1 scope: only `AfterCommit` + `Async`. `[SYNC]` is rejected at
//! declare time.

use std::time::{Duration, Instant};

use anyhow::Result;
use uni_db::{Uni, UniError};
use uni_plugin::QName;

async fn count_label(db: &Uni, label: &str) -> Result<i64> {
    let res = db
        .session()
        .query(&format!("MATCH (n:{label}) RETURN count(n) AS n"))
        .await?;
    Ok(res.rows()[0].get::<i64>("n")?)
}

/// Poll the count of `label` every 20ms until it reaches `want` or
/// `timeout` elapses; returns the last observed count. Fully async — no
/// nested `block_on`.
async fn wait_for_count(db: &Uni, label: &str, want: i64, timeout: Duration) -> i64 {
    let deadline = Instant::now() + timeout;
    loop {
        let c = count_label(db, label).await.unwrap_or(0);
        if c >= want || Instant::now() >= deadline {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// ACCEPTANCE — declare a trigger, commit a matching mutation in a
/// separate tx, await the async fire, and observe the action's write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_fires_on_commit() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareTrigger(
            'mycorp.audit',
            'CREATE ON :Person',
            'CREATE (:AuditLog {msg:"added"})'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Separate, committed tx that matches the trigger's event filter.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {name:'x'})").await?;
    tx.commit().await?;

    // Await the async after-commit fire.
    let n = wait_for_count(&db, "AuditLog", 1, Duration::from_secs(5)).await;
    assert!(
        n >= 1,
        "declared trigger never fired: expected an :AuditLog node after committing a :Person"
    );
    assert_eq!(count_label(&db, "AuditLog").await?, 1);

    Ok(())
}

/// REGRESSION — declaring kind "trigger" with a synthesizer installs
/// into `reg.triggers()` (non-empty) and NOT as a callable
/// `reg.procedure(qname)`. Directly asserts the WS-A bug is fixed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_lands_in_trigger_surface_not_procedure() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let registry = db.plugin_registry();
    let before = registry.triggers().len();

    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareTrigger(
            'mycorp.audit',
            'CREATE ON :Person',
            'CREATE (:AuditLog {msg:"added"})'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Landed in the trigger surface.
    assert_eq!(
        registry.triggers().len(),
        before + 1,
        "declared trigger did not register into reg.triggers()"
    );
    // NOT registered as a callable procedure (the old stealth-procedure bug).
    assert!(
        registry.procedure(&QName::new("mycorp", "audit")).is_none(),
        "declared trigger must NOT be a callable procedure"
    );

    Ok(())
}

/// `[SYNC]` is rejected at declare time (v1 supports only async
/// after-commit actions).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_rejects_sync_marker() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let baseline = db.plugin_registry().triggers().len();

    let tx = db.session().tx().await?;
    let res = tx
        .execute(
            r#"CALL uni.plugin.declareTrigger(
                'mycorp.audit',
                'CREATE ON :Person [SYNC]',
                'CREATE (:AuditLog {msg:"added"})'
            )"#,
        )
        .await;
    assert!(res.is_err(), "[SYNC] declared trigger must be rejected");
    let msg = format!("{:?}", res.err().unwrap()).to_lowercase();
    assert!(
        msg.contains("synchronous"),
        "error should explain synchronous actions are unsupported, got: {msg}"
    );

    // And nothing leaked into the trigger surface (a builtin baseline
    // trigger — `LabelAuditTrigger` — is always present; the rejected
    // declaration must not add to it).
    assert_eq!(
        db.plugin_registry().triggers().len(),
        baseline,
        "rejected [SYNC] declaration must not register a trigger"
    );
    Ok(())
}

/// A self-referential trigger (`CREATE ON :Person` whose action creates
/// another `:Person`) TERMINATES rather than driving an unbounded async
/// write storm. Because `execute_inner_query(Write)` writes straight to
/// main L0 + WAL (not through a trigger-dispatching commit), the action's
/// write does not re-enter the trigger path, so the chain is bounded by
/// construction; the depth guard is a defense-in-depth backstop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_referential_trigger_terminates() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareTrigger(
            'mycorp.spawn',
            'CREATE ON :Person',
            'CREATE (:Person {gen: 1})'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // One user-committed Person → trigger fires once → creates one more
    // Person, whose direct-write does NOT re-fire the trigger.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {name:'seed'})").await?;
    tx.commit().await?;

    // Wait for the fire, then give any (hypothetical) runaway chain time
    // to blow up, and assert the count is small + stable.
    let _ = wait_for_count(&db, "Person", 2, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let count = count_label(&db, "Person").await?;
    assert_eq!(
        count, 2,
        "self-referential trigger must terminate at 2 :Person nodes (seed + one action write), \
         got {count} — an unbounded storm would be far larger"
    );
    Ok(())
}

/// `WHEN n.age > 18` predicate fires only for matching rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_when_predicate_filters() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareTrigger(
            'mycorp.adults',
            'CREATE ON :Person WHEN n.age > 18',
            'CREATE (:AdultLog {ok:true})'
        )"#,
    )
    .await?;
    tx.commit().await?;

    // Below threshold — must NOT fire.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {name:'kid', age:10})").await?;
    tx.commit().await?;

    // Above threshold — must fire.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {name:'grown', age:40})")
        .await?;
    tx.commit().await?;

    let n = wait_for_count(&db, "AdultLog", 1, Duration::from_secs(5)).await;
    assert!(n >= 1, "predicate trigger never fired for the matching row");
    // Exactly one — the age:10 row was filtered out by the predicate.
    assert_eq!(
        count_label(&db, "AdultLog").await?,
        1,
        "predicate must have gated out the age:10 Person"
    );
    Ok(())
}

/// RESTART — declare a trigger against a persistent Uni, drop it, reopen
/// from the same path, and confirm the trigger re-installs into
/// `reg.triggers()` and still fires.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_survives_restart() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("meta").to_string_lossy().to_string();

    let baseline;
    {
        let db = Uni::open(path.clone()).build().await?;
        baseline = db.plugin_registry().triggers().len();
        let tx = db.session().tx().await?;
        tx.execute(
            r#"CALL uni.plugin.declareTrigger(
                'mycorp.audit',
                'CREATE ON :Person',
                'CREATE (:AuditLog {msg:"added"})'
            )"#,
        )
        .await?;
        tx.commit().await?;
        assert_eq!(db.plugin_registry().triggers().len(), baseline + 1);
        db.shutdown().await?;
    }

    // Reopen from the same path — reactivate_into_registry must re-install
    // the declared trigger into the trigger surface (baseline builtin
    // trigger + the reactivated declared one).
    let db = Uni::open(path).build().await?;
    assert_eq!(
        db.plugin_registry().triggers().len(),
        baseline + 1,
        "declared trigger did not survive restart into reg.triggers()"
    );

    // And it still fires.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {name:'x'})").await?;
    tx.commit().await?;

    let n = wait_for_count(&db, "AuditLog", 1, Duration::from_secs(5)).await;
    assert!(
        n >= 1,
        "restored declared trigger did not fire after restart"
    );
    Ok(())
}

/// Declare a trigger with `event_filter`, returning the declaration's result.
async fn declare_trigger(db: &Uni, qname: &str, event_filter: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        r#"CALL uni.plugin.declareTrigger(
            '{qname}',
            '{event_filter}',
            'CREATE (:PredLog {{ok:true}})'
        )"#
    ))
    .await?;
    tx.commit().await?;
    Ok(())
}

/// A `WHEN` predicate is compiled when the trigger is declared, by the same
/// function resolution a query's planner uses: a call to a function nothing
/// registers is refused there, naming the function, and nothing is installed.
/// It used to be accepted and to fail only when an event reached it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_with_unknown_function_is_refused_at_declaration() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let baseline = db.plugin_registry().triggers().len();

    let err = declare_trigger(
        &db,
        "mycorp.bad",
        "CREATE ON :Person WHEN nosuch.fn(n.age) > 1",
    )
    .await
    .expect_err("a predicate calling an unknown function must be refused");
    let msg = format!("{err:#}");
    assert!(msg.contains("Unknown function 'nosuch.fn'"), "{msg}");
    assert!(
        msg.contains("mycorp.bad"),
        "the error names the trigger: {msg}"
    );
    assert_eq!(
        db.plugin_registry().triggers().len(),
        baseline,
        "a refused declaration must not register a trigger"
    );

    // Later commits are unaffected.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 40})").await?;
    tx.commit().await?;
    Ok(())
}

/// A predicate that does not parse is refused at declaration too, rather than
/// failing every later commit when the trigger router compiles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_with_unparseable_predicate_is_refused_at_declaration() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let baseline = db.plugin_registry().triggers().len();
    let err = declare_trigger(&db, "mycorp.broken", "CREATE ON :Person WHEN n.age >")
        .await
        .expect_err("an unparseable predicate must be refused");
    let msg = format!("{err:#}");
    assert!(msg.contains("mycorp.broken"), "{msg}");
    assert_eq!(db.plugin_registry().triggers().len(), baseline);
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 40})").await?;
    tx.commit().await?;
    Ok(())
}

/// A predicate may call a registered plugin function: the trigger compiles
/// against the database's plugin registry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_predicate_calls_a_plugin_function() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareFunction(
            'mycorp.twice',
            '$x * 2',
            'int',
            '["x"]'
        )"#,
    )
    .await?;
    tx.commit().await?;
    declare_trigger(
        &db,
        "mycorp.twice_gate",
        "CREATE ON :Person WHEN mycorp.twice(n.age) > 50",
    )
    .await?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 10})").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 40})").await?;
    tx.commit().await?;

    let n = wait_for_count(&db, "PredLog", 1, Duration::from_secs(5)).await;
    assert_eq!(n, 1, "the predicate fired for the matching row only");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(count_label(&db, "PredLog").await?, 1);
    Ok(())
}

/// A `WHEN` predicate may call a function registered with `db.functions()`,
/// as a query may. The trigger compile registered only the plugin scalars, so
/// such a predicate was refused as calling an unknown function.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_predicate_calls_a_custom_function() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.functions()
        .register("doubleAge", |args| match args.first() {
            Some(uni_db::Value::Int(n)) => Ok(uni_db::Value::Int(n * 2)),
            _ => Ok(uni_db::Value::Null),
        })?;
    declare_trigger(
        &db,
        "mycorp.custom_gate",
        "CREATE ON :Person WHEN doubleAge(n.age) > 50",
    )
    .await?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 10})").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {age: 40})").await?;
    tx.commit().await?;

    let n = wait_for_count(&db, "PredLog", 1, Duration::from_secs(5)).await;
    assert_eq!(n, 1, "the predicate fired for the matching row only");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(count_label(&db, "PredLog").await?, 1);
    Ok(())
}

/// An event filter is `[VERB ('|' VERB)*] [ON target] [WHEN predicate]`:
/// a word in the verb list that is not a verb, an `ON` with no target and a
/// `WHEN` with no predicate are refused at declaration, naming the trigger
/// and the offending part. They used to fall back to "every event" (a
/// misspelt `CRAETE ON :Person` fired on every update and delete too) or to
/// drop the clause, with a log warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_with_a_malformed_filter_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let baseline = db.plugin_registry().triggers().len();
    for (filter, needle) in [
        ("CRAETE ON :Person", "CRAETE"),
        ("CREATE|FROB ON :Person", "FROB"),
        ("CREATE ON :Person WHEN", "WHEN"),
        ("CREATE ON", "ON"),
        ("CREATE ON -[:]-", "edge type"),
        // A property list: these were taken for a label or type of that
        // name, which nothing has, so the trigger never fired.
        ("UPDATE ON :Person(age)", "WHEN old.x <> n.x"),
        ("UPDATE ON :Person{age,name}", "WHEN old.x <> n.x"),
        ("UPDATE ON :Person.{age}", "WHEN old.x <> n.x"),
        ("UPDATE ON -[:KNOWS(since)]-", "WHEN old.x <> n.x"),
        ("UPDATE ON -[:KNOWS {since}]-", "edge type"),
        ("UPDATE ON -[:KNOWS]-(since)", "WHEN old.x <> n.x"),
        ("UPDATE ON <-[:KNOWS]-", "WHEN old.x <> n.x"),
        ("UPDATE OF age ON :Person", "UPDATE OF age"),
        ("UPDATE ON :Person [age]", "[age]"),
    ] {
        let err = declare_trigger(&db, "mycorp.malformed", filter)
            .await
            .expect_err(filter);
        assert!(
            matches!(
                err.downcast_ref::<UniError>(),
                Some(UniError::InvalidArgument { arg, .. }) if arg == "event_filter"
            ),
            "{filter}: {err:?}"
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("mycorp.malformed") && msg.contains(needle),
            "{filter}: {msg}"
        );
    }
    assert_eq!(
        db.plugin_registry().triggers().len(),
        baseline,
        "a refused declaration must not register a trigger"
    );
    Ok(())
}

/// An empty event filter, or one with no verb list, means every verb: the
/// documented meaning, with no warning. `''` fires on node and edge creates,
/// updates and deletes; `ON :Person` on every `:Person` event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_trigger_with_no_verbs_fires_on_every_verb() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    declare_trigger(&db, "mycorp.everything", "").await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Item {v: 1})-[:REL]->(:Item {v: 2})")
        .await?;
    tx.commit().await?;
    // Two node creates and one edge create.
    let n = wait_for_count(&db, "PredLog", 3, Duration::from_secs(5)).await;
    assert!(n >= 3, "creates: {n}");
    let tx = db.session().tx().await?;
    tx.execute("MATCH (i:Item {v: 1}) SET i.v = 3").await?;
    tx.commit().await?;
    let n = wait_for_count(&db, "PredLog", 4, Duration::from_secs(5)).await;
    assert!(n >= 4, "update: {n}");
    let tx = db.session().tx().await?;
    tx.execute("MATCH (i:Item) DETACH DELETE i").await?;
    tx.commit().await?;
    let n = wait_for_count(&db, "PredLog", 7, Duration::from_secs(5)).await;
    assert!(n >= 7, "deletes: {n}");
    Ok(())
}

/// Find the declared-plugin sidecar under `root`.
fn find_sidecar(root: &std::path::Path) -> Option<std::path::PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.ends_with("_system/declared_plugins.json") {
                return Some(path);
            }
        }
    }
    None
}

/// A trigger declaration stored by an earlier release with a filter that no
/// longer parses (a misspelt verb that used to fall back to every event) does
/// not stop the database from opening: it is not installed, and
/// `listDeclared` reports it inactive so it can be dropped and declared again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_trigger_whose_filter_no_longer_parses_is_inactive_after_reopen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("meta").to_string_lossy().to_string();
    let baseline;
    {
        let db = Uni::open(path.clone()).build().await?;
        baseline = db.plugin_registry().triggers().len();
        declare_trigger(&db, "mycorp.legacy", "CREATE ON :Person").await?;
        db.shutdown().await?;
    }
    let sidecar = find_sidecar(tmp.path()).expect("declared-plugin sidecar");
    let stored = std::fs::read_to_string(&sidecar)?;
    assert!(stored.contains("CREATE ON :Person"), "{stored}");
    std::fs::write(
        &sidecar,
        stored.replace("CREATE ON :Person", "CRAETE ON :Person"),
    )?;

    let db = Uni::open(path).build().await?;
    assert_eq!(
        db.plugin_registry().triggers().len(),
        baseline,
        "a declaration whose filter does not parse must not be installed"
    );
    let rows = db
        .session()
        .query("CALL uni.plugin.listDeclared() YIELD qname, active RETURN qname, active")
        .await?;
    let legacy = rows
        .rows()
        .iter()
        .find(|r| r.get::<String>("qname").ok().as_deref() == Some("mycorp.legacy"))
        .expect("the declaration is still listed");
    assert!(!legacy.get::<bool>("active")?, "it is listed as inactive");
    Ok(())
}
