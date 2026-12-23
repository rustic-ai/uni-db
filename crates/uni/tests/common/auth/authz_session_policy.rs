// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A policy registered on a session's own registry restricts that session.
//!
//! `Session::plugin_registry()` accepts an `AuthzPolicy`, and no statement
//! consulted it: the registration succeeded and refused nothing. Both the
//! instance's policies and the session's are asked, and any refusal wins, so a
//! session policy narrows what the session may do and never widens it.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_session_policy)'

// Rust guideline compliant

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniError, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry};

/// Refuses what names `Secret` (or every label), and every verb of `verbs`.
struct Refuse {
    secret: bool,
    verbs: &'static [&'static str],
}

/// No `Secret`, no schema change, nothing on the database as a whole.
const NARROW: Refuse = Refuse {
    secret: true,
    verbs: &["schema", "dbms"],
};
const ALLOW_ALL: Refuse = Refuse {
    secret: false,
    verbs: &[],
};

impl AuthzPolicy for Refuse {
    fn check(&self, _: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        let label = self.secret && r.labels.iter().any(|l| l == "Secret");
        Ok(if label || self.verbs.contains(&a.verb.as_str()) {
            Decision::Deny {
                reason: format!("no {} {:?}", a.verb, r.labels),
            }
        } else {
            Decision::Allow
        })
    }
}

fn register(registry: &Arc<PluginRegistry>, id: &str, policy: Refuse) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new(id), &caps, registry);
    r.authz_policy(Arc::new(policy))?;
    r.commit_to_registry()?;
    Ok(())
}

async fn store() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    let mut schema = db.schema();
    for label in ["Doc", "Secret"] {
        schema = schema
            .label(label)
            .property_nullable("t", DataType::String)
            .property_nullable("v", DataType::Vector { dimensions: 2 })
            .done();
    }
    schema
        .edge_type("LINKS", &["Doc", "Secret"], &["Doc", "Secret"])
        .apply()
        .await?;
    db.session()
        .run(
            "CREATE (:Doc {t: 'open', v: [1.0, 0.0]})-[:LINKS]->\
             (:Secret {t: 'classified', v: [1.0, 0.0]})",
        )
        .await?;
    // A READ body whose label is known only when it runs.
    db.session()
        .run(
            "CALL uni.plugin.declareProcedure('t.near', 'WITH \"Secret\" AS l CALL \
             uni.vector.query(l, \"v\", [1.0, 0.0], 5) YIELD vid RETURN vid', 'READ', '[]', '[]')",
        )
        .await?;
    db.flush().await?;
    Ok(db)
}

fn note<T>(ran: &mut Vec<String>, what: &str, r: uni_db::Result<T>) {
    match r {
        Err(UniError::AuthorizationDenied { .. }) => {}
        Ok(_) => ran.push(format!("{what}: ran")),
        Err(e) => ran.push(format!("{what}: other error {e}")),
    }
}

const READS: &[&str] = &[
    "MATCH (s:Secret) RETURN s.t",
    "MATCH (n) RETURN n.t",
    "CALL uni.vector.query('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    // Known only when it runs.
    "CALL uni.vector.query($l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "UNWIND [$l] AS l CALL uni.vector.query(l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "MATCH (d:Doc) RETURN id(d) AS vid UNION ALL \
     CALL uni.vector.query($l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL t.near() YIELD row_json RETURN row_json",
    "CALL uni.algo.wcc({nodeQuery: 'MATCH (s:Secret) RETURN id(s) AS id', edgeQuery: \
     'MATCH (a:Secret)-[:LINKS]->(b:Secret) RETURN id(a) AS source, id(b) AS target'}, {}) \
     YIELD nodeId RETURN nodeId",
];

const WRITES: &[&str] = &[
    "CREATE (:Secret {t: 'x'})",
    "MATCH (s:Secret) SET s.t = 'x'",
    "CREATE LABEL Other (x INT)",
    "CALL uni.schema.createLabel('Other', {})",
    "CALL uni.periodic.submit('CREATE (:Secret {t: \"x\"})') YIELD submitted RETURN submitted",
    "CALL uni.plugin.declareProcedure('t.r', 'MATCH (s:Secret) RETURN s.t', 'READ', '[]', '[]')",
    "CALL uni.plugin.declareTrigger('t.tr', 'CREATE ON :Secret', 'CREATE (:Doc)')",
];

/// Everything `s` can be asked to do that [`NARROW`] refuses, and what of it
/// was not refused.
async fn not_refused(s: &Session) -> Result<Vec<String>> {
    let mut ran = Vec::new();
    let l = || ("l", Value::from("Secret"));
    for c in READS {
        let one = |r: uni_db::Result<()>, how: &str, ran: &mut Vec<String>| {
            note(ran, &format!("{how} {c}"), r)
        };
        let q = || s.query_with(c).param(l().0, l().1);
        one(q().fetch_all().await.map(drop), "query_with", &mut ran);
        one(q().profile().await.map(drop), "profile", &mut ran);
        let cursor = match q().cursor().await {
            Ok(cursor) => cursor.collect_remaining().await.map(drop),
            Err(e) => Err(e),
        };
        one(cursor, "cursor", &mut ran);
        let p = s.prepare(c).await?;
        one(p.execute(&[l()]).await.map(drop), "prepared", &mut ran);
        let tx = s.tx().await?;
        let r = tx.query_with(c).param(l().0, l().1).fetch_all().await;
        one(r.map(drop), "tx.query_with", &mut ran);
        // A statement refused while it runs ends its transaction.
        tx.rollback();
        let tx = s.tx().await?;
        let r = tx.prepare(c).await?.execute(&[l()]).await;
        one(r.map(drop), "tx.prepare", &mut ran);
        tx.rollback();
        if !c.contains('$') {
            one(s.query(c).await.map(drop), "query", &mut ran);
        }
    }
    note(&mut ran, "explain", s.query_with(READS[0]).explain().await);
    for c in WRITES {
        note(&mut ran, &format!("run {c}"), s.run(*c).await);
        let tx = s.tx().await?;
        note(&mut ran, &format!("tx.execute {c}"), tx.execute(c).await);
        tx.rollback();
    }
    let retry = s.execute_with_retry(WRITES[0]).await;
    note(&mut ran, "execute_with_retry", retry);

    let program = "CREATE RULE r AS MATCH (s:Secret) YIELD KEY s";
    let call = "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid";
    for p in [program, call] {
        note(&mut ran, &format!("locy {p}"), s.locy(p).await);
        note(&mut ran, "locy_with", s.locy_with(p).run().await);
        let prepared = s.prepare_locy(p).await?.execute(&[]).await;
        note(&mut ran, "prepare_locy", prepared);
        let tx = s.tx().await?;
        note(&mut ran, "tx.locy", tx.locy(p).await);
        tx.rollback();
    }
    note(&mut ran, "locy explain", s.locy_with(program).explain());

    let tx = s.tx().await?;
    let rows = || vec![[("t".to_owned(), Value::from("x"))].into()];
    let r = tx.bulk_insert_vertices("Secret", rows()).await;
    note(&mut ran, "bulk_insert_vertices", r);
    let mut bulk = tx.bulk_writer().build()?;
    let r = bulk.insert_vertices("Secret", rows()).await;
    if !matches!(
        r.as_ref().map_err(|e| e.downcast_ref::<UniError>()),
        Err(Some(UniError::AuthorizationDenied { .. }))
    ) {
        ran.push(format!("bulk_writer: {r:?}"));
    }
    bulk.abort().await?;
    tx.rollback();
    Ok(ran)
}

/// What [`NARROW`] allows keeps running.
async fn still_runs(s: &Session) -> Result<()> {
    for c in [
        "MATCH (d:Doc) RETURN d.t",
        "CALL uni.vector.query('Doc', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    ] {
        assert!(!s.query(c).await?.is_empty(), "{c}");
        assert!(!s.prepare(c).await?.execute(&[]).await?.is_empty(), "{c}");
    }
    s.run("CREATE (:Doc {t: 'more'})").await?;
    s.locy("CREATE RULE r AS MATCH (d:Doc) YIELD KEY d").await?;
    s.flush().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_session_policy_restricts_every_entry_point() -> Result<()> {
    for instance in [None, Some(ALLOW_ALL)] {
        let with = instance.is_some();
        let db = store().await?;
        if let Some(policy) = instance {
            register(db.plugin_registry(), "instance", policy)?;
        }
        let s = db.session();
        register(s.plugin_registry(), "narrow", NARROW)?;
        let ran = not_refused(&s).await?;
        assert!(
            ran.is_empty(),
            "instance policy: {with}; {} not refused:\n{}",
            ran.len(),
            ran.join("\n")
        );
        note_fork(&s).await?;
        still_runs(&s).await?;
        // A clone is the same session; another session is not restricted.
        assert!(
            s.clone()
                .query("MATCH (s:Secret) RETURN s.t")
                .await
                .is_err()
        );
        let other = db.session();
        assert_eq!(other.query("MATCH (s:Secret) RETURN s.t").await?.len(), 1);
        assert!(!db.label_exists("Other").await?);
    }
    Ok(())
}

/// Creating a fork is `dbms`.
async fn note_fork(s: &Session) -> Result<()> {
    let r = s.fork("refused").await.map(drop);
    assert!(
        matches!(r, Err(UniError::AuthorizationDenied { .. })),
        "{r:?}"
    );
    Ok(())
}

/// A session policy cannot allow what the instance's refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_session_policy_never_loosens() -> Result<()> {
    let db = store().await?;
    register(db.plugin_registry(), "instance", NARROW)?;
    let s = db.session();
    register(s.plugin_registry(), "open", ALLOW_ALL)?;
    let ran = not_refused(&s).await?;
    assert!(ran.is_empty(), "{}", ran.join("\n"));
    still_runs(&s).await
}

/// Transactions, prepared statements and streams opened before the policy was
/// registered are judged by it from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_session_policy_reaches_what_is_already_open() -> Result<()> {
    let db = store().await?;
    let s = db.session();
    let c = "MATCH (s:Secret) RETURN s.t";
    let prepared = s.prepare(c).await?;
    let program = s
        .prepare_locy("CREATE RULE r AS MATCH (s:Secret) YIELD KEY s")
        .await?;
    let tx = s.tx().await?;
    let mut stream = s.watch();
    assert_eq!(prepared.execute(&[]).await?.len(), 1);
    program.execute(&[]).await?;
    assert_eq!(tx.query(c).await?.len(), 1);

    register(s.plugin_registry(), "narrow", NARROW)?;
    let mut ran = Vec::new();
    note(&mut ran, "prepared", prepared.execute(&[]).await);
    note(&mut ran, "prepared locy", program.execute(&[]).await);
    note(&mut ran, "tx", tx.query(c).await);
    assert!(ran.is_empty(), "{}", ran.join("\n"));
    tx.rollback();

    let owner = db.session();
    owner.run("CREATE (:Secret {t: 's2'})").await?;
    owner.run("CREATE (:Doc {t: 'd2'})").await?;
    let n = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await?
        .expect("open");
    assert_eq!(n.labels_affected, ["Doc"], "{n:?}");
    Ok(())
}

/// A fork is not a way out: it starts with its parent's session policies, at
/// any depth, whether the fork existed or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_session_policy_follows_the_session_onto_forks() -> Result<()> {
    let db = store().await?;
    let creator = db.session();
    drop(creator.fork("existing").await?);
    let s = db.session();
    // Without `dbms` in the way, so forks can be created too.
    register(
        s.plugin_registry(),
        "narrow",
        Refuse {
            secret: true,
            verbs: &["schema"],
        },
    )?;
    let existing = s.fork("existing").await?;
    let created = s.fork("created").await?;
    let nested = created.fork("nested").await?;
    for (name, fork) in [
        ("existing", &existing),
        ("created", &created),
        ("nested", &nested),
    ] {
        let ran = not_refused(fork).await?;
        assert!(ran.is_empty(), "{name}: {}", ran.join("\n"));
        still_runs(fork).await?;
        // The fork's schema is changed under the same policy.
        let r = fork.fork_schema().label("ForkOnly").apply().await;
        assert!(
            matches!(r, Err(UniError::AuthorizationDenied { .. })),
            "{name}: {r:?}"
        );
    }
    // Another session's view of the same fork is its own.
    let other = db.session().fork("existing").await?;
    assert_eq!(other.query("MATCH (s:Secret) RETURN s.t").await?.len(), 1);
    // A policy of the fork's session stays on the fork.
    let plain = db.session();
    let fork = plain.fork("existing").await?;
    register(fork.plugin_registry(), "narrow", NARROW)?;
    assert!(fork.query("MATCH (s:Secret) RETURN s.t").await.is_err());
    assert_eq!(plain.query("MATCH (s:Secret) RETURN s.t").await?.len(), 1);
    Ok(())
}
