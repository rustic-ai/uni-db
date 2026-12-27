// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Phased hooks `on_execute_start` and `on_abort` fire at the engine points
//! they describe: once per statement right before it executes (a `Reject`
//! stops it), and whenever a transaction ends without committing.

// Rust guideline compliant

use std::sync::{Arc, Mutex};

use uni_db::UniError;
use uni_db::api::Uni;
use uni_plugin::errors::HookOutcome;
use uni_plugin::traits::hook::{
    AbortContext, ExecuteContext, ParseContext, SessionHook as PluginSessionHook,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<String>>,
    reject_start: bool,
}

impl Recorder {
    fn push(&self, e: String) {
        self.events.lock().expect("events mutex").push(e);
    }
    fn events(&self) -> Vec<String> {
        self.events.lock().expect("events mutex").clone()
    }
    fn count(&self, prefix: &str) -> usize {
        self.events()
            .iter()
            .filter(|e| e.starts_with(prefix))
            .count()
    }
}

impl PluginSessionHook for Recorder {
    fn on_parse(&self, _ctx: &ParseContext<'_>) -> HookOutcome {
        self.push("parse".to_owned());
        HookOutcome::Continue
    }
    fn on_execute_start(&self, ctx: &ExecuteContext<'_>) -> HookOutcome {
        self.push(format!("start:{}", ctx.session_id));
        if self.reject_start {
            return HookOutcome::Reject {
                reason: "start rejected by test".to_owned(),
            };
        }
        HookOutcome::Continue
    }
    fn on_abort(&self, ctx: &AbortContext<'_>) {
        self.push(format!("abort:{}", ctx.reason));
    }
}

fn install(db: &Uni, id: &str, hook: Arc<Recorder>) {
    let caps = CapabilitySet::from_iter_of([Capability::Hook]);
    let mut r = PluginRegistrar::new(PluginId::new(id), &caps, db.plugin_registry());
    r.hook(hook as Arc<dyn PluginSessionHook>).expect("hook");
    r.commit_to_registry().expect("commit");
}

#[tokio::test(flavor = "multi_thread")]
async fn on_execute_start_fires_once_per_statement_after_parse() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let rec = Arc::new(Recorder::default());
    install(&db, "hk_start", Arc::clone(&rec));
    let s = db.session();
    s.query("MATCH (n) RETURN count(n) AS c").await?;
    s.query("MATCH (n) RETURN count(n) AS c").await?; // plan-cache hit
    let ev = rec.events();
    assert_eq!(rec.count("start:"), 2, "{ev:?}");
    assert_eq!(ev[0], "parse");
    assert_eq!(ev[1], format!("start:{}", s.id()));

    // A statement that fails to parse never starts executing.
    assert!(s.query("MATCH (n RETURN n").await.is_err());
    assert_eq!(rec.count("start:"), 2, "{:?}", rec.events());

    // A transaction statement and a Locy program each fire once.
    let tx = s.tx().await?;
    tx.execute("CREATE (:Hk {v: 1})").await?;
    tx.commit().await?;
    assert_eq!(rec.count("start:"), 3);
    s.locy("CREATE RULE r AS MATCH (n:Hk) YIELD KEY n\nQUERY r RETURN n")
        .await?;
    assert_eq!(rec.count("start:"), 4, "{:?}", rec.events());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn on_execute_start_reject_blocks_query() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (:Hk {v: 1})").await?;
    tx.commit().await?;

    let rec = Arc::new(Recorder {
        reject_start: true,
        ..Recorder::default()
    });
    install(&db, "hk_reject", Arc::clone(&rec));
    let err = s
        .query("MATCH (n:Hk) RETURN n.v AS v")
        .await
        .expect_err("a rejecting on_execute_start stops the query");
    match err {
        UniError::HookRejected { message } => {
            assert!(message.contains("start rejected by test"), "{message}");
        }
        other => panic!("expected HookRejected, got {other:?}"),
    }
    let tx = s.tx().await?;
    assert!(tx.execute("CREATE (:Hk {v: 2})").await.is_err());
    tx.rollback();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn on_abort_fires_on_rollback() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let rec = Arc::new(Recorder::default());
    install(&db, "hk_abort_rb", Arc::clone(&rec));
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (:Hk {v: 1})").await?;
    tx.rollback();
    assert_eq!(rec.count("abort:"), 1, "{:?}", rec.events());
    assert!(rec.events().contains(&"abort:rollback".to_owned()));

    // A committed transaction does not abort.
    let tx = s.tx().await?;
    tx.execute("CREATE (:Hk {v: 2})").await?;
    tx.commit().await?;
    assert_eq!(rec.count("abort:"), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn on_abort_fires_on_drop_uncommitted() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let rec = Arc::new(Recorder::default());
    install(&db, "hk_abort_drop", Arc::clone(&rec));
    let s = db.session();
    {
        let tx = s.tx().await?;
        tx.execute("CREATE (:Hk {v: 1})").await?;
    }
    assert_eq!(rec.count("abort:"), 1, "{:?}", rec.events());
    assert!(rec.events()[rec.events().len() - 1].starts_with("abort:dropped"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn on_abort_fires_once_on_failed_commit() -> anyhow::Result<()> {
    struct RejectCommit;
    impl PluginSessionHook for RejectCommit {
        fn before_commit(&self, _ctx: &uni_plugin::traits::hook::CommitContext<'_>) -> HookOutcome {
            HookOutcome::Reject {
                reason: "no commits".to_owned(),
            }
        }
    }
    let db = Uni::in_memory().build().await?;
    let rec = Arc::new(Recorder::default());
    install(&db, "hk_abort_fail", Arc::clone(&rec));
    let caps = CapabilitySet::from_iter_of([Capability::Hook]);
    let mut r = PluginRegistrar::new(
        PluginId::new("hk_reject_commit"),
        &caps,
        db.plugin_registry(),
    );
    r.hook(Arc::new(RejectCommit) as Arc<dyn PluginSessionHook>)?;
    r.commit_to_registry()?;

    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (:Hk {v: 1})").await?;
    assert!(tx.commit().await.is_err());
    assert_eq!(rec.count("abort:"), 1, "{:?}", rec.events());
    let last = rec.events().last().cloned().unwrap_or_default();
    assert!(last.starts_with("abort:commit failed"), "{last}");
    assert!(last.contains("no commits"), "{last}");
    Ok(())
}
