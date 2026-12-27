// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement deep enough to run on a stack of its own is judged as any other.
//!
//! A deep statement is planned and polled on a larger stack, and its subquery
//! expressions and `UNION` branches run on other threads besides. Who the
//! statement runs for is a task-local there, and a call judged without it is
//! judged as the anonymous principal's, without the session's own policies.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_deep_stack)'

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use uni_db::Session;
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};
use uni_query::deep_stack;

use super::authz_reroute::{as_user, is_denied, store};

/// Clauses that change nothing and need a stack of their own.
fn deep(n: usize) -> String {
    format!("WITH 0 AS x {}", "WITH x AS x ".repeat(n))
}

const CALL: &str = "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid";

/// Statements that read `Secret`, named or computed, each on a deep stack.
fn reads() -> Vec<String> {
    let p = deep(150);
    vec![
        format!("{p} MATCH (s:Secret) RETURN s.t AS v"),
        format!("{p} {CALL} RETURN vid AS v"),
        format!("{p} MATCH (d:Doc) WHERE EXISTS {{ {CALL} RETURN vid }} RETURN d.t AS v"),
        format!("{p} MATCH (d:Doc) RETURN COUNT {{ {CALL} RETURN vid }} AS v"),
        format!("{p} MATCH (d:Doc) RETURN COLLECT {{ {CALL} RETURN vid }} AS v"),
        format!("MATCH (d:Doc) WHERE EXISTS {{ {p} {CALL} RETURN vid }} RETURN d.t AS v"),
        format!("MATCH (d:Doc) RETURN COLLECT {{ {p} {CALL} RETURN vid }} AS v"),
        format!(
            "{p} MATCH (d:Doc) RETURN [(d)-[:LIKES*0..1]->(e:Doc) \
             WHERE EXISTS {{ {CALL} RETURN vid }} | e.t] AS v"
        ),
        format!("{p} {CALL} RETURN vid AS v UNION RETURN 1 AS v"),
        format!(
            "{p} MATCH (d:Doc) WHERE EXISTS {{ {CALL} RETURN vid }} RETURN d.t AS v \
             UNION RETURN 'a' AS v"
        ),
        format!("{p} CALL {{ {CALL} RETURN vid }} RETURN vid AS v"),
    ]
}

/// Statements that write, or write what they read of `Secret`.
fn writes() -> Vec<String> {
    let p = deep(150);
    vec![
        format!("{p} CREATE (:Secret {{t: 'x'}})"),
        format!("{p} MATCH (s:Secret) SET s.t = 'x'"),
        format!("{p} CREATE (:Doc {{t: toString(COUNT {{ {CALL} RETURN vid }})}})"),
        format!("{p} MATCH (d:Doc) SET d.t = toString(COUNT {{ {CALL} RETURN vid }})"),
        format!("{p} {CALL} CREATE (:Doc {{t: toString(vid)}})"),
    ]
}

/// Every way `s` runs `read`: whether it was refused, or what happened.
async fn read_routes(s: &Session, read: &str) -> Vec<(&'static str, uni_db::Result<usize>)> {
    let prepared = async {
        let p = s.prepare(read).await?;
        p.execute(&[]).await?;
        Ok(p.execute(&[]).await?.len())
    };
    let in_tx = async {
        let tx = s.tx().await?;
        let r = tx.query(read).await.map(|r| r.len());
        tx.rollback();
        r
    };
    let tx_prepared = async {
        let tx = s.tx().await?;
        let r = async { Ok(tx.prepare(read).await?.execute(&[]).await?.len()) }.await;
        tx.rollback();
        r
    };
    let cursor = async {
        let c = s.query_with(read).cursor().await?;
        Ok(c.collect_remaining().await?.len())
    };
    vec![
        ("query", s.query(read).await.map(|r| r.len())),
        ("cached plan", s.query(read).await.map(|r| r.len())),
        ("cursor", cursor.await),
        (
            "profile",
            s.query_with(read).profile().await.map(|(r, _)| r.len()),
        ),
        ("prepared", prepared.await),
        ("transaction", in_tx.await),
        ("prepared in transaction", tx_prepared.await),
    ]
}

async fn write_routes(s: &Session, write: &str) -> Vec<(&'static str, uni_db::Result<usize>)> {
    let in_tx = async {
        let tx = s.tx().await?;
        let r = tx.execute(write).await.map(|_| 0);
        tx.rollback();
        r
    };
    let tx_prepared = async {
        let tx = s.tx().await?;
        let r = async { Ok(tx.prepare(write).await?.execute(&[]).await?.len()) }.await;
        tx.rollback();
        r
    };
    vec![
        ("run", s.run(write).await.map(|_| 0)),
        ("transaction", in_tx.await),
        ("prepared in transaction", tx_prepared.await),
    ]
}

/// Locy programs: a rule whose body reads `Secret`, and plain statements.
fn programs() -> Vec<String> {
    let any: Vec<String> = (0..40).map(|i| format!("d.t <> 'x{i}'")).collect();
    let any = any.join(" AND ");
    vec![
        format!(
            "CREATE RULE r AS MATCH (d:Doc) WHERE EXISTS {{ {CALL} RETURN vid }} AND {any} \
             YIELD KEY d"
        ),
        format!("{} {CALL} RETURN vid", deep(150)),
        format!("{} MATCH (s:Secret) RETURN s.t", deep(150)),
    ]
}

/// What of the above `s` was not refused.
async fn not_refused(s: &Session) -> Vec<String> {
    let mut wrong = Vec::new();
    for read in reads() {
        for (how, r) in read_routes(s, &read).await {
            if !is_denied(&r) {
                wrong.push(format!("{how} ..{}: {r:?}", tail(&read)));
            }
        }
    }
    for write in writes() {
        for (how, r) in write_routes(s, &write).await {
            if !is_denied(&r) {
                wrong.push(format!("{how} ..{}: {r:?}", tail(&write)));
            }
        }
    }
    for program in programs() {
        let r = s.locy(&program).await.map(|_| ());
        if !is_denied(&r) {
            wrong.push(format!("locy ..{}: {r:?}", tail(&program)));
        }
    }
    wrong
}

fn tail(cypher: &str) -> &str {
    &cypher[cypher.len().saturating_sub(120)..]
}

fn assert_deep() {
    for cypher in reads().iter().chain(&writes()).chain(&programs()[1..]) {
        assert!(
            deep_stack::bytes_for_statement(cypher) > 0,
            "runs on an ordinary stack: {}",
            tail(cypher)
        );
    }
}

/// Refuses what names `Secret`, whoever asks, and counts the refusals it was
/// asked for while on a larger stack.
#[derive(Default)]
struct NoSecret {
    on_a_larger_stack: AtomicUsize,
}

impl AuthzPolicy for NoSecret {
    fn check(&self, _: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        if !r.labels.iter().any(|l| l == "Secret") {
            return Ok(Decision::Allow);
        }
        if deep_stack::needed() > 0 {
            self.on_a_larger_stack.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Decision::Deny {
            reason: format!("no {}", a.verb),
        })
    }
}

/// A policy of the instance refuses the principal it bars, and only that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_deep_stack_barred_principal() -> Result<()> {
    assert_deep();
    let db = store().await?;
    let wrong = not_refused(&as_user(db.session(), "barred")).await;
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));

    let owner = as_user(db.session(), "owner");
    let mut refused = Vec::new();
    for read in reads() {
        for (how, r) in read_routes(&owner, &read).await {
            if r.is_err() {
                refused.push(format!("{how} ..{}: {r:?}", tail(&read)));
            }
        }
    }
    for write in writes() {
        for (how, r) in write_routes(&owner, &write).await {
            if r.is_err() {
                refused.push(format!("{how} ..{}: {r:?}", tail(&write)));
            }
        }
    }
    for program in programs() {
        if let Err(e) = owner.locy(&program).await {
            refused.push(format!("locy ..{}: {e:?}", tail(&program)));
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
    Ok(())
}

/// So does a policy only the session has, for a session with no principal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_deep_stack_session_policy() -> Result<()> {
    assert_deep();
    let db = store().await?;
    let s = db.session();
    let policy = Arc::new(NoSecret::default());
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("narrow"), &caps, s.plugin_registry());
    r.authz_policy(policy.clone())?;
    r.commit_to_registry()?;

    let wrong = not_refused(&s).await;
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    let asked = policy.on_a_larger_stack.load(Ordering::Relaxed);
    assert!(asked > 0, "no statement was judged on a larger stack");
    // The policy is this session's alone.
    db.session().query(&reads()[1]).await?;
    Ok(())
}

/// A trigger's action is judged when it is declared, however deep it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_deep_stack_trigger_action() -> Result<()> {
    let db = store().await?;
    let p = deep(150);
    let bodies = [
        format!("{p} CREATE (:Secret)"),
        format!("{p} MATCH (s:Secret) CREATE (:Copy)"),
        format!(
            "{p} CALL uni.vector.query(\"Sec\" + \"ret\", \"v\", [1.0, 0.0], 5) YIELD vid \
             CREATE (:Copy {{of: vid}})"
        ),
    ];
    for (i, body) in bodies.iter().enumerate() {
        assert!(deep_stack::bytes_for_statement(body) > 0);
        let declare = format!(
            "CALL uni.plugin.declareTrigger('t.d{i}', 'CREATE ON :Doc', '{body}') \
             YIELD registered RETURN registered"
        );
        let r = as_user(db.session(), "barred")
            .run(&declare)
            .await
            .map(drop);
        assert!(is_denied(&r), "..{}: {r:?}", tail(body));
        as_user(db.session(), "owner").run(&declare).await?;
    }
    Ok(())
}
