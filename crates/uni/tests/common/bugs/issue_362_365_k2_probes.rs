// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! K2 probes from the #362-#365 class audit (RFC 2026-12-19, §2 K2): plan
//! walkers that covered only some variants. Each test asserts the correct
//! behaviour, so a failure confirms the candidate. Every oracle is a fresh
//! count read after the operation.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(issue_362_365_class)'

// Rust guideline compliant

#![allow(clippy::all)]

use anyhow::Result;
use uni_db::{Uni, UniConfig, Value};

fn no_flush() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    }
}

async fn count(db: &Uni, q: &str) -> Result<i64> {
    let r = db.session().query(q).await?;
    Ok(r.rows()[0].get::<i64>("c")?)
}

async fn exec(db: &Uni, q: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(q).await?;
    tx.commit().await?;
    Ok(())
}

async fn p_values(db: &Uni) -> Result<Vec<Value>> {
    let r = db
        .session()
        .query("MATCH (n:P) RETURN n.p AS p ORDER BY n.p")
        .await?;
    Ok(r.rows()
        .iter()
        .map(|row| row.value("p").cloned().unwrap_or(Value::Null))
        .collect())
}

// ── 1. read-only check misses FOREACH ────────────────────────────────────────

/// `Session::query` is the read path: a FOREACH-wrapped SET must be refused
/// exactly as a plain SET is, and must not change data.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p1_session_query_rejects_foreach_write() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;

    let plain = db.session().query("MATCH (n:P) SET n.p = 5").await;
    let after_plain = p_values(&db).await?;
    let foreach = db
        .session()
        .query("MATCH (n:P) FOREACH (x IN [1] | SET n.p = x)")
        .await;
    let after_foreach = p_values(&db).await?;
    db.flush().await?;
    let after_flush = p_values(&db).await?;
    eprintln!(
        "[p1 session] plain SET err={} -> {after_plain:?}; FOREACH err={:?} -> {after_foreach:?}; after flush {after_flush:?}",
        plain.is_err(),
        foreach.as_ref().err().map(|e| e.to_string())
    );
    assert!(
        plain.is_err(),
        "contract control: Session::query must refuse SET"
    );
    assert!(
        foreach.is_err(),
        "Session::query must refuse a FOREACH-wrapped SET like a plain SET"
    );
    assert_eq!(
        after_foreach,
        vec![Value::Int(0)],
        "data changed by a read-path query"
    );
    Ok(())
}

/// `tx.query` must treat a FOREACH-wrapped SET the same as a plain SET.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p1_tx_query_foreach_matches_plain_set() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;

    let tx = db.session().tx().await?;
    let plain = tx.query("MATCH (n:P) SET n.p = 5").await;
    let plain_commit = tx.commit().await;
    let after_plain = p_values(&db).await?;

    let tx = db.session().tx().await?;
    let foreach = tx
        .query("MATCH (n:P) FOREACH (x IN [1] | SET n.p = x)")
        .await;
    let foreach_commit = tx.commit().await;
    let after_foreach = p_values(&db).await?;
    db.flush().await?;
    let after_flush = p_values(&db).await?;
    eprintln!(
        "[p1 tx] plain SET ok={} commit_ok={} -> {after_plain:?}; FOREACH ok={} commit_ok={} -> {after_foreach:?}; after flush {after_flush:?}",
        plain.is_ok(),
        plain_commit.is_ok(),
        foreach.is_ok(),
        foreach_commit.is_ok()
    );
    assert_eq!(
        plain.is_ok(),
        foreach.is_ok(),
        "tx.query must classify FOREACH SET like plain SET"
    );
    if plain.is_ok() {
        assert_eq!(
            after_foreach,
            vec![Value::Int(1)],
            "FOREACH SET accepted but not applied"
        );
    } else {
        assert_eq!(
            after_foreach, after_plain,
            "FOREACH SET rejected yet changed data"
        );
    }
    Ok(())
}

// ── 2. FOREACH-body MERGE runs as CREATE ─────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p2_foreach_merge_dedups() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "FOREACH (x IN [1, 1] | MERGE (:N {k: x}))").await?;
    let n = count(&db, "MATCH (n:N) RETURN count(n) AS c").await?;
    eprintln!("[p2 dedup] :N count = {n}");
    assert_eq!(n, 1, "FOREACH MERGE over [1,1] must create one node");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p2_foreach_merge_matches_existing() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:N {k: 1})").await?;
    exec(
        &db,
        "FOREACH (x IN [1] | MERGE (n:N {k: x}) ON MATCH SET n.hit = true)",
    )
    .await?;
    let n = count(&db, "MATCH (n:N) RETURN count(n) AS c").await?;
    let hit = count(&db, "MATCH (n:N) WHERE n.hit = true RETURN count(n) AS c").await?;
    eprintln!("[p2 match] :N count = {n}, hit count = {hit}");
    assert_eq!(n, 1, "MERGE must match the existing node, not create");
    assert_eq!(hit, 1, "ON MATCH SET must run on the matched node");
    Ok(())
}

// ── 3. Apply cache replays writes below Union / Traverse ─────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p3_union_subquery_writes_per_row() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    let tx = db.session().tx().await?;
    let r = tx
        .query(
            "UNWIND [1, 1, 1] AS x CALL { CREATE (:A) RETURN 1 AS v \
             UNION ALL CREATE (:B) RETURN 2 AS v } RETURN count(*) AS c",
        )
        .await?;
    let rows = r.rows()[0].get::<i64>("c")?;
    tx.commit().await?;
    let a = count(&db, "MATCH (n:A) RETURN count(n) AS c").await?;
    let b = count(&db, "MATCH (n:B) RETURN count(n) AS c").await?;
    eprintln!("[p3 union] rows={rows} :A={a} :B={b}");
    assert_eq!((a, b), (3, 3), "each outer row must run the write subquery");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p3_traverse_over_create_writes_per_row() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    let tx = db.session().tx().await?;
    let r = tx
        .query(
            "UNWIND [1, 1, 1] AS x CALL { WITH x CREATE (a:C {x: x})-[:R]->(:D) \
             WITH a MATCH (a)-[:R]->(d:D) RETURN d } RETURN count(*) AS c",
        )
        .await?;
    let rows = r.rows()[0].get::<i64>("c")?;
    tx.commit().await?;
    let c = count(&db, "MATCH (n:C) RETURN count(n) AS c").await?;
    // Control: the same write with no read above it in the subquery.
    let tx = db.session().tx().await?;
    tx.query("UNWIND [1, 1, 1] AS x CALL { WITH x CREATE (a:E {x: x})-[:R]->(:D) RETURN a } RETURN count(*) AS c")
        .await?;
    tx.commit().await?;
    let e = count(&db, "MATCH (n:E) RETURN count(n) AS c").await?;
    eprintln!("[p3 traverse] rows={rows} :C={c}; control (no MATCH above CREATE) :E={e}");
    assert_eq!(c, 3, "each outer row must run the write subquery");
    Ok(())
}

// ── 4. tx.query authorization of a FOREACH write (RFC K2 candidate) ──────────

/// Records the verb and the resource of every authorization request.
struct Recorder {
    seen: std::sync::Arc<std::sync::Mutex<Vec<(String, uni_plugin::traits::connector::Resource)>>>,
}

impl uni_plugin::traits::connector::AuthzPolicy for Recorder {
    fn check(
        &self,
        _principal: &uni_plugin::traits::connector::Principal,
        action: &uni_plugin::traits::connector::Action,
        resource: &uni_plugin::traits::connector::Resource,
    ) -> std::result::Result<
        uni_plugin::traits::connector::Decision,
        uni_plugin::traits::connector::AuthzError,
    > {
        self.seen
            .lock()
            .unwrap()
            .push((action.verb.clone(), resource.clone()));
        Ok(uni_plugin::traits::connector::Decision::Allow)
    }
}

type Seen =
    std::sync::Arc<std::sync::Mutex<Vec<(String, uni_plugin::traits::connector::Resource)>>>;

fn record_authz(db: &Uni) -> Result<Seen> {
    use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};
    let seen: Seen = Default::default();
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(
        PluginId::new("k2-authz-recorder"),
        &caps,
        db.plugin_registry(),
    );
    r.authz_policy(std::sync::Arc::new(Recorder {
        seen: std::sync::Arc::clone(&seen),
    }))?;
    r.commit_to_registry()?;
    Ok(seen)
}

/// `tx.query` authorizes a statement under `"read"` only when the read-only
/// oracle passes it. A FOREACH-wrapped SET writes, so it must be authorized
/// under a write verb exactly as the plain SET is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p4_tx_query_authorizes_foreach_write_as_write() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;
    let seen = record_authz(&db)?;

    let verb_of = |q: &'static str| {
        let db = &db;
        let seen = &seen;
        async move {
            seen.lock().unwrap().clear();
            let tx = db.session().tx().await?;
            let _ = tx.query(q).await;
            tx.rollback();
            let verbs: Vec<String> = seen
                .lock()
                .unwrap()
                .iter()
                .map(|(v, _)| v.clone())
                .collect();
            anyhow::Ok(verbs)
        }
    };
    let plain = verb_of("MATCH (n:P) SET n.p = 5").await?;
    let foreach = verb_of("MATCH (n:P) FOREACH (x IN [1] | SET n.p = x)").await?;
    eprintln!("[p4 authz] plain SET verbs={plain:?}; FOREACH SET verbs={foreach:?}");
    assert!(
        !plain.is_empty() && !plain.contains(&"read".to_owned()),
        "contract control: a plain SET is not authorized as a read: {plain:?}"
    );
    assert_eq!(
        foreach, plain,
        "a FOREACH-wrapped SET must be authorized under the same verb as a plain SET"
    );
    Ok(())
}

/// The authorization resource lists the operations and labels a statement
/// touches at any depth, `CALL {}` bodies and expression subqueries included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p4_authz_resource_covers_subquery_bodies() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    let seen = record_authz(&db)?;
    let tx = db.session().tx().await?;
    let _ = tx
        .query(
            "CALL { CREATE (:Secret {k: 1}) } \
             WITH 1 AS one WHERE EXISTS { MATCH (:Hidden) } RETURN one",
        )
        .await;
    tx.rollback();
    let recorded = seen.lock().unwrap().clone();
    eprintln!("[p4 resource] {recorded:?}");
    let (verb, res) = recorded
        .first()
        .cloned()
        .expect("one authorization request");
    assert_ne!(verb, "read", "a CALL {{ CREATE }} is not a read");
    assert!(
        res.operations.contains(&"write".to_owned()),
        "operations must name the CALL {{}} body's write: {:?}",
        res.operations
    );
    for label in ["Secret", "Hidden"] {
        assert!(
            res.labels.contains(&label.to_owned()),
            "labels must name `{label}` from a subquery body: {:?}",
            res.labels
        );
    }
    Ok(())
}

// ── 5. Found by the context-matrix generator (querygen::context) ─────────────

/// A statement that ends in a unit subquery returns no rows. It failed with
/// "cannot name the result columns" because the no-RETURN `LIMIT 0` wrap knew
/// only the write clauses, not a trailing `CALL { … }`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p5_statement_ending_in_unit_call() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;
    let tx = db.session().tx().await?;
    let r = tx
        .query("MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = x }")
        .await?;
    assert!(r.rows().is_empty(), "no RETURN, no rows: {:?}", r.rows());
    tx.commit().await?;
    assert_eq!(
        p_values(&db).await?,
        vec![Value::Int(2)],
        "the last row's write"
    );
    Ok(())
}

/// A correlated writing subquery runs once per outer row, and each run sees
/// the earlier runs' writes, as separate statements would: `n.p` ends at
/// 0 + 1 + 2 = 3. It ended at 2: every outer row carried the imported `n`'s
/// properties as of the MATCH, and the body read them from those columns.
/// The apply operator now reads back, before each row, the entities an
/// earlier run wrote (`WriteMark`); the rest of the class is in
/// `bugs::apply_write_visibility`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p5_correlated_call_rows_see_earlier_rows() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;
    exec(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = n.p + x }",
    )
    .await?;
    assert_eq!(p_values(&db).await?, vec![Value::Int(3)]);
    Ok(())
}

/// A standalone unit subquery before a RETURN: the apply operator's output has
/// no columns, and building it indexed the first column accumulator (panic).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p5_standalone_unit_call_then_return() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    let tx = db.session().tx().await?;
    let r = tx.query("CALL { CREATE (:X) } RETURN 1 AS one").await?;
    assert_eq!(r.rows().len(), 1, "one row: {:?}", r.rows());
    tx.commit().await?;
    assert_eq!(count(&db, "MATCH (n:X) RETURN count(n) AS c").await?, 1);
    Ok(())
}

/// Each row of a SET sees the writes of the rows before it, as running the SET
/// once per row does. Every row carried its own pre-write copy of `n`, so the
/// last row wrote `0 + 2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p5_set_rows_see_earlier_rows() -> Result<()> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "CREATE (:P {p: 0})").await?;
    exec(
        &db,
        "MATCH (n:P) UNWIND [1, 1, 2] AS x SET n.p = coalesce(n.p, 0) + x",
    )
    .await?;
    assert_eq!(p_values(&db).await?, vec![Value::Int(4)]);
    // The same through a FOREACH run once per input row.
    exec(&db, "MATCH (n:P) SET n.p = 0").await?;
    exec(
        &db,
        "MATCH (n:P) UNWIND [1, 1, 2] AS y FOREACH (x IN [y] | SET n.p = coalesce(n.p, 0) + x)",
    )
    .await?;
    assert_eq!(p_values(&db).await?, vec![Value::Int(4)], "FOREACH per row");
    Ok(())
}
