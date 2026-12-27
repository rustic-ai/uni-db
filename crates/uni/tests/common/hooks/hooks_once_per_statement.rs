// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The before and after hooks run exactly once for every statement, on every
//! route, however the statement ends.
//!
//! `session.locy_with`, the statements of a transaction, cursors and
//! `EXPLAIN` ran some of the hooks or none, so a hook that audits or refuses
//! statements could be passed by choosing another entry point. A statement
//! that failed had no after hook at all.

// The hooks added to a session are deprecated and still supported.
#![allow(deprecated)]
// Rust guideline compliant

use std::sync::{Arc, Mutex};

use anyhow::Result;
use uni_db::api::hooks::LegacyHookAdapter;
use uni_db::{HookContext, QueryMetrics, Session, SessionHook, Uni, UniError};
use uni_plugin::errors::HookOutcome;
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::traits::hook::{
    ExecuteContext, ParseContext, QueryMetrics as PhasedMetrics, SessionHook as PhasedHook,
    StatementOutcome,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

const READ: &str = "MATCH (n:Item) RETURN n.v AS v";
const WRITE: &str = "CREATE (:Item {v: 3})";
const LOCY: &str = "CREATE RULE r AS MATCH (n:Item) YIELD KEY n.v AS v\nQUERY r RETURN v";
const DERIVE: &str = "MATCH (n:Item) CREATE (:Copy {v: n.v})";
/// Plans, and fails as it runs.
const FAILS: &str = "MATCH (n:Item) RETURN 1 / (n.v - n.v) AS v";

type Log = Arc<Mutex<Vec<String>>>;

/// Records the phases it is called in, with the text of the statement.
struct Phased(Log);

impl PhasedHook for Phased {
    fn on_parse(&self, ctx: &ParseContext<'_>) -> HookOutcome {
        self.0.lock().unwrap().push(format!("parse {}", ctx.source));
        HookOutcome::Continue
    }
    fn on_execute_end(&self, ctx: &ExecuteContext<'_>, _metrics: &PhasedMetrics) {
        let outcome = ctx.outcome.expect("a statement that ended has an outcome");
        let mut log = self.0.lock().unwrap();
        log.push(format!("end {outcome:?} {}", ctx.source));
    }
}

/// The same for the hooks added to a session.
struct Added(Log);

impl SessionHook for Added {
    fn before_query(&self, ctx: &HookContext) -> uni_common::Result<()> {
        let mut log = self.0.lock().unwrap();
        log.push(format!("before {}", ctx.query_text));
        Ok(())
    }
    fn after_query_outcome(
        &self,
        ctx: &HookContext,
        _metrics: &QueryMetrics,
        outcome: StatementOutcome,
    ) {
        let mut log = self.0.lock().unwrap();
        log.push(format!("after {outcome:?} {}", ctx.query_text));
    }
}

/// A hook written before there was an outcome.
struct Earlier(Log);

impl SessionHook for Earlier {
    fn after_query(&self, ctx: &HookContext, _metrics: &QueryMetrics) {
        let mut log = self.0.lock().unwrap();
        log.push(format!("after {}", ctx.query_text));
    }
}

/// Refuses every statement.
struct Refuses;

impl PhasedHook for Refuses {
    fn on_parse(&self, _ctx: &ParseContext<'_>) -> HookOutcome {
        HookOutcome::Reject {
            reason: "refused by the test".to_owned(),
        }
    }
}

/// Denies every statement.
struct Denies;

impl AuthzPolicy for Denies {
    fn check(&self, _: &Principal, _: &Action, _: &Resource) -> Result<Decision, AuthzError> {
        Ok(Decision::Deny {
            reason: "denied by the test".to_owned(),
        })
    }
}

fn register(db: &Uni, id: &str, add: impl FnOnce(&mut PluginRegistrar<'_>)) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Hook, Capability::Authz]);
    let mut registrar = PluginRegistrar::new(PluginId::new(id), &caps, db.plugin_registry());
    add(&mut registrar);
    registrar.commit_to_registry()?;
    Ok(())
}

async fn database() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.session()
        .run("CREATE (:Item {v: 1}), (:Item {v: 2})")
        .await?;
    Ok(db)
}

/// A session with a hook of each kind, both writing to the returned log.
fn hooked(db: &Uni) -> Result<(Session, Log)> {
    let log = Log::default();
    let phased = Arc::new(Phased(Arc::clone(&log)));
    register(db, "test-once-hook", |r| {
        r.hook(phased).expect("a hook is registered");
    })?;
    let mut session = db.session();
    session.add_hook("once", Added(Arc::clone(&log)));
    Ok((session, log))
}

fn drain(log: &Log) -> Vec<String> {
    std::mem::take(&mut *log.lock().unwrap())
}

/// Asserts that both hooks saw one statement `text`, and its end.
fn assert_once(log: &Log, route: &str, text: &str, outcome: StatementOutcome) {
    assert_eq!(
        drain(log),
        vec![
            format!("before {text}"),
            format!("parse {text}"),
            format!("after {outcome:?} {text}"),
            format!("end {outcome:?} {text}"),
        ],
        "{route}"
    );
}

#[tokio::test]
async fn hooks_run_once_for_each_statement_of_a_session() -> Result<()> {
    let db = database().await?;
    let (session, log) = hooked(&db)?;
    let done =
        |route: &str, text: &str| assert_once(&log, route, text, StatementOutcome::Completed);

    session.query(READ).await?;
    done("query", READ);
    session.query(READ).await?;
    done("query, cached plan", READ);
    session.run(READ).await?;
    done("run, a read", READ);
    session.run(WRITE).await?;
    done("run, a write", WRITE);
    session.query_with(READ).fetch_all().await?;
    done("query_with.fetch_all", READ);
    let limited = session.query_with(READ).max_memory(1 << 30);
    limited.fetch_all().await?;
    done("query_with.fetch_all, with limits", READ);
    session.query_with(READ).explain().await?;
    done("query_with.explain", READ);
    session.query_with(READ).profile().await?;
    done("query_with.profile", READ);
    let cursor = session.query_with(READ).cursor().await?;
    cursor.collect_remaining().await?;
    done("query_with.cursor", READ);

    let prepared = session.prepare(READ).await?;
    assert!(drain(&log).is_empty(), "preparing runs nothing");
    prepared.execute(&[]).await?;
    done("prepare.execute", READ);
    prepared.bind().execute().await?;
    done("prepare.bind.execute", READ);

    session.locy(LOCY).await?;
    done("locy", LOCY);
    session.locy_with(LOCY).run().await?;
    done("locy_with.run", LOCY);
    session.locy_with(LOCY).profile().await?;
    done("locy_with.profile", LOCY);
    session.locy_with(LOCY).explain()?;
    done("locy_with.explain", LOCY);
    let prepared = session.prepare_locy(LOCY).await?;
    prepared.execute(&[]).await?;
    done("prepare_locy.execute", LOCY);
    Ok(())
}

#[tokio::test]
async fn hooks_run_once_for_each_statement_of_a_transaction() -> Result<()> {
    let db = database().await?;
    let derived = db.session().locy(DERIVE).await?.into_inner();
    let derived = derived.derived_fact_set.expect("the program writes");
    let (session, log) = hooked(&db)?;
    let done =
        |route: &str, text: &str| assert_once(&log, route, text, StatementOutcome::Completed);

    let tx = session.tx().await?;
    tx.query(READ).await?;
    done("query", READ);
    tx.execute(WRITE).await?;
    done("execute", WRITE);
    tx.execute_with(WRITE).run().await?;
    done("execute_with.run", WRITE);
    tx.execute_with(WRITE).profile().await?;
    done("execute_with.profile", WRITE);
    tx.query_with(READ).fetch_all().await?;
    done("query_with.fetch_all", READ);
    tx.query_with(WRITE).execute().await?;
    done("query_with.execute", WRITE);
    tx.query_with(READ).profile().await?;
    done("query_with.profile", READ);
    let cursor = tx.query_with(READ).cursor().await?;
    cursor.collect_remaining().await?;
    done("query_with.cursor", READ);
    tx.prepare(WRITE).await?.execute(&[]).await?;
    done("prepare.execute", WRITE);
    tx.locy(LOCY).await?;
    done("locy", LOCY);
    tx.locy_with(LOCY).run().await?;
    done("locy_with.run", LOCY);
    tx.locy_with(LOCY).profile().await?;
    done("locy_with.profile", LOCY);
    tx.prepare_locy(LOCY).await?.execute(&[]).await?;
    done("prepare_locy.execute", LOCY);
    tx.apply_with(derived).allow_stale().run().await?;
    done("apply_with.run", "<locy-apply>");
    tx.rollback();
    assert!(drain(&log).is_empty(), "ending a transaction runs no query");
    Ok(())
}

#[tokio::test]
async fn hooks_see_a_statement_that_fails() -> Result<()> {
    let db = database().await?;
    let (session, log) = hooked(&db)?;
    let failed = |route: &str, text: &str| assert_once(&log, route, text, StatementOutcome::Failed);

    assert!(session.query(FAILS).await.is_err());
    failed("query", FAILS);
    assert!(session.query_with(FAILS).profile().await.is_err());
    failed("query_with.profile", FAILS);
    let cursor = session.query_with(FAILS).cursor().await?;
    assert!(cursor.collect_remaining().await.is_err());
    failed("query_with.cursor", FAILS);
    // The text a hook gets need not parse.
    let unparsable = "MATCH (n RETURN n";
    assert!(session.query(unparsable).await.is_err());
    failed("query, unparsable", unparsable);
    assert!(session.run(unparsable).await.is_err());
    failed("run, unparsable", unparsable);
    let undefined = "QUERY nothing RETURN x";
    assert!(session.locy(undefined).await.is_err());
    failed("locy, undefined rule", undefined);

    let tx = session.tx().await?;
    assert!(tx.query(FAILS).await.is_err());
    failed("tx.query", FAILS);
    assert!(tx.query(READ).await.is_err());
    assert!(
        drain(&log).is_empty(),
        "a rollback-only transaction starts no statement"
    );
    Ok(())
}

#[tokio::test]
async fn hooks_see_a_statement_that_is_dropped() -> Result<()> {
    let db = database().await?;
    let (session, log) = hooked(&db)?;

    let cursor = session.query_with(READ).cursor().await?;
    assert_eq!(drain(&log).len(), 2, "an open cursor has not ended");
    drop(cursor);
    assert_eq!(
        drain(&log),
        vec![
            format!("after Cancelled {READ}"),
            format!("end Cancelled {READ}")
        ]
    );

    // One statement larger than a poll, dropped after the first.
    let long = "UNWIND range(1, 300) AS a UNWIND range(1, 300) AS b \
                RETURN sum(a * b) AS s";
    let running = tokio::time::timeout(std::time::Duration::ZERO, session.query(long));
    let ended = running.await.is_ok();
    let outcome = if ended {
        StatementOutcome::Completed
    } else {
        StatementOutcome::Cancelled
    };
    assert_once(&log, "a dropped future", long, outcome);

    let token = tokio_util::sync::CancellationToken::new();
    token.cancel();
    let cancelled = session.query_with(READ).cancellation_token(token);
    assert!(matches!(
        cancelled.fetch_all().await,
        Err(UniError::Cancelled)
    ));
    assert_once(&log, "a token", READ, StatementOutcome::Cancelled);
    Ok(())
}

/// A hook that implements `after_query` alone is still called, however the
/// statement ends, added to the session or installed as a plugin.
#[tokio::test]
async fn a_hook_without_the_outcome_is_called() -> Result<()> {
    let db = database().await?;
    let log = Log::default();
    let adapter = LegacyHookAdapter::new("earlier", Arc::new(Earlier(Arc::clone(&log))));
    register(&db, "test-earlier-hook", |r| {
        r.hook(Arc::new(adapter)).expect("a hook is registered");
    })?;
    let mut session = db.session();
    session.add_hook("earlier", Earlier(Arc::clone(&log)));

    session.query(READ).await?;
    assert_eq!(drain(&log), vec![format!("after {READ}"); 2]);
    assert!(session.query(FAILS).await.is_err());
    assert_eq!(drain(&log), vec![format!("after {FAILS}"); 2]);
    Ok(())
}

/// A hook installed as a plugin gets the outcome too.
#[tokio::test]
async fn an_installed_hook_gets_the_outcome() -> Result<()> {
    let db = database().await?;
    let log = Log::default();
    let adapter = LegacyHookAdapter::new("added", Arc::new(Added(Arc::clone(&log))));
    register(&db, "test-installed-hook", |r| {
        r.hook(Arc::new(adapter)).expect("a hook is registered");
    })?;
    assert!(db.session().query(FAILS).await.is_err());
    assert_eq!(
        drain(&log),
        vec![format!("before {FAILS}"), format!("after Failed {FAILS}")]
    );
    Ok(())
}

/// A hook that refuses holds on every route, and what it refused never ran.
#[tokio::test]
async fn a_refusing_hook_holds_on_every_route() -> Result<()> {
    let db = database().await?;
    let derived = db.session().locy(DERIVE).await?.into_inner();
    let derived = derived.derived_fact_set.expect("the program writes");
    let session = db.session();
    let prepared = session.prepare(READ).await?;
    let program = session.prepare_locy(LOCY).await?;
    // One transaction for each write: a refused statement poisons its own. And
    // one session for each: a session has one open transaction at a time.
    let writer = db.session();
    let tx = writer.tx().await?;
    let tx_with = db.session().tx().await?;
    let tx_locy = db.session().tx().await?;
    let tx_apply = db.session().tx().await?;
    register(&db, "test-refusing-hook", |r| {
        r.hook(Arc::new(Refuses)).expect("a hook is registered");
    })?;

    let mut passed = Vec::new();
    let mut expect = |route: &str, error: Option<UniError>| {
        if !matches!(error, Some(UniError::HookRejected { .. })) {
            passed.push(format!("{route}: {error:?}"));
        }
    };
    expect("query", session.query(READ).await.err());
    expect("run", session.run(WRITE).await.err());
    let with = || session.query_with(READ);
    expect("query_with", with().fetch_all().await.err());
    expect("cursor", with().cursor().await.err());
    expect("profile", with().profile().await.err());
    expect("explain", with().explain().await.err());
    expect("prepared", prepared.execute(&[]).await.err());
    expect("locy", session.locy(LOCY).await.err());
    expect("locy_with", session.locy_with(LOCY).run().await.err());
    expect("prepared locy", program.execute(&[]).await.err());
    expect("tx.execute", tx.execute(WRITE).await.err());
    expect(
        "tx.query_with",
        tx_with.query_with(WRITE).execute().await.err(),
    );
    expect("tx.locy", tx_locy.locy(LOCY).await.err());
    let applied = tx_apply.apply_with(derived).allow_stale().run().await;
    expect("tx.apply", applied.err());
    assert!(passed.is_empty(), "{}", passed.join("\n"));

    // A refusal holds nothing back: `run` was refused on `session`, a write of
    // an open transaction on `writer`, and both open another transaction.
    session.tx().await?.rollback();
    drop(tx);
    writer.tx().await?.rollback();
    Ok(())
}

/// The policies decide first: a hook never sees what they refuse.
#[tokio::test]
async fn a_denied_statement_reaches_no_hook() -> Result<()> {
    let db = database().await?;
    let (session, log) = hooked(&db)?;
    let tx = session.tx().await?;
    register(&db, "test-denying-policy", |r| {
        r.authz_policy(Arc::new(Denies))
            .expect("a policy is registered");
    })?;

    assert!(session.query(READ).await.is_err());
    assert!(session.query_with(READ).cursor().await.is_err());
    assert!(session.locy_with(LOCY).run().await.is_err());
    assert!(tx.execute(WRITE).await.is_err());
    assert_eq!(drain(&log), Vec::<String>::new());
    Ok(())
}

/// Every route counts its statement, once.
#[tokio::test]
async fn session_metrics_count_every_route_once() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    session.query(READ).await?;
    session.query_with(READ).fetch_all().await?;
    let cursor = session.query_with(READ).cursor().await?;
    cursor.collect_remaining().await?;
    session.prepare(READ).await?.execute(&[]).await?;
    let tx = session.tx().await?;
    tx.query(READ).await?;
    tx.commit().await?;
    session.locy_with(LOCY).run().await?;

    let metrics = session.metrics();
    assert_eq!(metrics.queries_executed, 5);
    assert_eq!(metrics.locy_evaluations, 1);
    assert!(
        metrics.total_rows_returned >= 10,
        "two rows from each of five statements, not {}",
        metrics.total_rows_returned
    );
    Ok(())
}
