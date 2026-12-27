// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a policy is asked does not depend on the plan.
//!
//! Planning moves predicates, drops columns nothing reads and hands long
//! lists on by reference; plans are cached and shared between sessions, and a
//! prepared statement runs behind its transaction's gate. A statement is
//! judged by its text and each call by the values it is made with, so none of
//! this may hide a label, and none may refuse what is allowed.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_plan_rewrites)'

// Rust guideline compliant

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniError, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Refuses `barred` what names `Secret` and `allow_list` what names anything
/// but `Doc` and `LIKES`; fails for everyone while `broken`.
#[derive(Default)]
struct LabelPolicy {
    broken: AtomicBool,
}

impl AuthzPolicy for LabelPolicy {
    fn check(&self, p: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(AuthzError("the policy store is down".to_owned()));
        }
        let refused = match p.id.as_str() {
            "barred" => r.labels.iter().any(|l| l == "Secret"),
            "allow_list" => {
                r.labels.iter().any(|l| l != "Doc") || r.rel_types.iter().any(|t| t != "LIKES")
            }
            _ => false,
        };
        Ok(if refused {
            Decision::Deny {
                reason: format!("{} may not {}", p.id, a.verb),
            }
        } else {
            Decision::Allow
        })
    }
}

fn register(db: &Uni) -> Result<Arc<LabelPolicy>> {
    let policy = Arc::new(LabelPolicy::default());
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("rewrites"), &caps, db.plugin_registry());
    r.authz_policy(policy.clone())?;
    r.commit_to_registry()?;
    Ok(policy)
}

fn principal(id: &str) -> Arc<Principal> {
    Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::default(),
    })
}

fn as_user(db: &Uni, id: &str) -> Session {
    db.session().with_principal(principal(id))
}

async fn fill(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property_nullable("t", DataType::String)
        .done()
        .label("Secret")
        .property_nullable("t", DataType::String)
        .done()
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .edge_type("LOOSE", &[], &[])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Doc {t: 'a'})-[:LIKES]->(:Doc {t: 'b'}), (:Secret {t: 'c'})")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(())
}

fn is_denied<T>(r: &uni_db::Result<T>) -> bool {
    matches!(r, Err(UniError::AuthorizationDenied { .. }))
}

fn outcome(r: &uni_db::Result<uni_db::QueryResult>) -> String {
    match r {
        Ok(rows) => format!("ran, {} rows", rows.len()),
        Err(e) => format!("{e:.200}"),
    }
}

/// Reads of `Secret` whose plan drops, moves or never runs the read.
const UNREAD: &[&str] = &[
    "MATCH (d:Doc), (s:Secret) RETURN d.t",
    "MATCH (s:Secret) WITH 1 AS one RETURN one",
    "MATCH (s:Secret) RETURN count(*) AS n",
    "MATCH (s:Secret) RETURN 1 AS one LIMIT 0",
    "UNWIND [1, 2] AS i CALL { MATCH (s:Secret) RETURN s.t AS t } RETURN i",
    "MATCH (d:Doc) OPTIONAL MATCH (s:Secret) WHERE s.t = d.t RETURN d.t",
    "MATCH (d:Doc) WHERE false AND EXISTS { MATCH (s:Secret) } RETURN d.t",
    "MATCH (d:Doc) WITH d, [(s:Secret)-[:LIKES]->(:Doc) | s.t] AS unread RETURN d.t",
    "UNWIND range(1, 3) AS i WITH i, 'Secret' AS l CALL uni.schema.labelInfo(l) YIELD property \
     RETURN i",
    "WITH 'Secret' AS l UNWIND range(1, 3) AS i CALL uni.schema.labelInfo(l) YIELD property \
     WITH i UNWIND [1, 2] AS j RETURN i, j",
    "CALL { RETURN 'Secret' AS l UNION RETURN 'Doc' AS l } CALL uni.schema.labelInfo(l) \
     YIELD property RETURN 1 AS one",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_read_the_plan_drops_is_still_judged() -> Result<()> {
    let db = Uni::temporary().build().await?;
    fill(&db).await?;
    // Clones of one session share its plans.
    let shared = db.session();
    let mut ran = Vec::new();
    for c in UNREAD {
        let before = shared.query(c).await?;
        // Prepared while nothing judges.
        let prepared = as_user(&db, "barred").prepare(c).await?;
        ran.push((*c, before.len(), prepared));
    }
    register(&db)?;
    let mut wrong = Vec::new();
    for (c, rows, prepared) in ran {
        let owner = shared.clone().with_principal(principal("owner"));
        let r = owner.query(c).await;
        if r.as_ref().map(|r| r.len()).ok() != Some(rows) {
            wrong.push(format!("owner: {c}: {}", outcome(&r)));
        }
        for user in ["barred", "allow_list"] {
            let s = shared.clone().with_principal(principal(user));
            let tx = s.tx().await?;
            for (how, r) in [
                ("cached", s.query(c).await),
                ("query_with", s.query_with(c).fetch_all().await),
                ("tx", tx.query(c).await),
            ] {
                if !is_denied(&r) {
                    wrong.push(format!("{user} {how}: {c}: {}", outcome(&r)));
                }
            }
            tx.rollback();
        }
        let r = prepared.execute(&[]).await;
        if !is_denied(&r) {
            wrong.push(format!("prepared: {c}: {}", outcome(&r)));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A list of 1 KB or more leaves a subquery by reference. The policy sees
/// what it holds, in the columnar engine and in the row engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_long_list_of_labels_is_judged_by_its_items() -> Result<()> {
    let db = Uni::temporary().build().await?;
    fill(&db).await?;
    register(&db)?;
    let labels = |last: &str| {
        format!(
            "CALL {{ UNWIND range(1, 600) AS i \
             RETURN collect(CASE WHEN i = 600 THEN '{last}' ELSE 'Doc' END) AS ls }} "
        )
    };
    let calls = [
        "CALL uni.algo.wcc(ls, ['LIKES']) YIELD nodeId",
        "CALL uni.algo.wcc({nodeLabels: ls, edgeTypes: ['LIKES']}, {}) YIELD nodeId",
        "WITH {nodeLabels: ls, edgeTypes: ['LIKES']} AS g CALL uni.algo.wcc(g, {}) YIELD nodeId",
        "WITH ls[599..] AS some UNWIND some AS l CALL uni.schema.labelInfo(l) YIELD property",
    ];
    let mut wrong = Vec::new();
    for call in calls {
        for user in ["barred", "allow_list"] {
            for write in [false, true] {
                let tail = if write {
                    // Runs the statement in a transaction, with a write in it.
                    " WITH 1 AS one CREATE (:Doc {t: 'w'}) RETURN 1 AS x"
                } else {
                    " RETURN 1 AS x"
                };
                let secret = format!("{}{call}{tail}", labels("Secret"));
                let doc = format!("{}{call}{tail}", labels("Doc"));
                let tx = as_user(&db, user).tx().await?;
                let r = tx.query(&doc).await;
                if !matches!(&r, Ok(rows) if !rows.is_empty()) {
                    wrong.push(format!("{user}: {doc}: {}", outcome(&r)));
                }
                let r = tx.query(&secret).await;
                if !is_denied(&r) {
                    wrong.push(format!("{user}: {secret}: {}", outcome(&r)));
                }
                tx.rollback();
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A prepared statement passes its transaction's gate and the policy, and
/// either one refuses it.
#[tokio::test]
async fn authz_a_prepared_statement_needs_the_transaction_and_the_policy() -> Result<()> {
    let db = Uni::temporary().build().await?;
    fill(&db).await?;
    let insert = "CREATE (:Secret {t: 'new'})";
    let barred = as_user(&db, "barred");

    // Allowed when prepared, refused by a policy registered since: the
    // refusal ends the transaction's statements, as a live one does.
    let tx = barred.tx().await?;
    let prepared = tx.prepare(insert).await?;
    prepared.execute(&[]).await?;
    register(&db)?;
    let r = prepared.execute(&[]).await;
    assert!(is_denied(&r), "{}", outcome(&r));
    let r = prepared.execute(&[]).await;
    assert!(
        matches!(r, Err(UniError::TransactionRollbackOnly)),
        "{}",
        outcome(&r)
    );
    assert!(tx.commit().await.is_err());

    // The live path answers the same.
    let tx = barred.tx().await?;
    assert!(is_denied(&tx.query(insert).await));
    assert!(matches!(
        tx.query("MATCH (d:Doc) RETURN d").await,
        Err(UniError::TransactionRollbackOnly)
    ));
    tx.rollback();

    // Once the transaction ended, that is the answer, refused or not.
    for user in ["barred", "owner"] {
        for commit in [true, false] {
            let tx = as_user(&db, user).tx().await?;
            let prepared = tx.prepare(insert).await?;
            if commit {
                tx.commit().await?;
            } else {
                tx.rollback();
            }
            let r = prepared.execute(&[]).await;
            assert!(
                matches!(r, Err(UniError::TransactionAlreadyCompleted)),
                "{user}, commit {commit}: {}",
                outcome(&r)
            );
        }
    }
    let stored = db
        .session()
        .query("MATCH (s:Secret) WHERE s.t = 'new' RETURN s")
        .await?;
    assert_eq!(stored.len(), 0);
    Ok(())
}

/// A policy that cannot decide refuses, whatever is asked of it.
#[tokio::test]
async fn authz_a_policy_that_fails_refuses() -> Result<()> {
    let db = Uni::temporary().build().await?;
    fill(&db).await?;
    let policy = register(&db)?;
    let session = as_user(&db, "owner");
    let read = "MATCH (d:Doc) RETURN d.t";
    let call = "WITH 'Doc' AS l CALL uni.schema.labelInfo(l) YIELD property RETURN property";
    let prepared = session.prepare(read).await?;
    session.query(read).await?;
    let tx = session.tx().await?;
    let writer = as_user(&db, "owner").tx().await?;
    let runner = as_user(&db, "owner");
    policy.broken.store(true, Ordering::Relaxed);
    let ran: Vec<&str> = [
        ("query", is_denied(&session.query(read).await)),
        ("call", is_denied(&session.query(call).await)),
        (
            "explain",
            is_denied(&session.query_with(read).explain().await),
        ),
        ("prepared", is_denied(&prepared.execute(&[]).await)),
        ("run", is_denied(&runner.run("CREATE (:Doc)").await)),
        ("tx", is_denied(&tx.query(read).await)),
        (
            "typed write",
            is_denied(
                &writer
                    .bulk_insert_vertices("Doc", vec![Default::default()])
                    .await,
            ),
        ),
    ]
    .into_iter()
    .filter_map(|(how, denied)| (!denied).then_some(how))
    .collect();
    assert!(ran.is_empty(), "not refused: {ran:?}");
    Ok(())
}

/// Overwrites every data file of the vertex tables below `dir`.
fn break_vertex_tables(dir: &Path, broken: &mut usize) {
    for entry in std::fs::read_dir(dir).expect("readable").flatten() {
        let path = entry.path();
        if path.is_dir() {
            break_vertex_tables(&path, broken);
        } else if path.extension().is_some_and(|e| e == "lance")
            && path.to_string_lossy().contains("vert")
        {
            std::fs::write(&path, b"not a data file").expect("writable");
            *broken += 1;
        }
    }
}

/// The labels of an edge's endpoints are looked up for the policy. When that
/// read fails, the write is refused with the failure.
#[tokio::test]
async fn authz_a_failed_label_lookup_refuses_the_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8");
    let db = Uni::open(path).build().await?;
    fill(&db).await?;
    let ids = db
        .session()
        .query("MATCH (n) RETURN id(n) AS i ORDER BY i")
        .await?;
    let ids: Vec<uni_db::Vid> = ids
        .rows()
        .iter()
        .map(|r| match r.values() {
            [Value::Int(i)] => uni_db::Vid::from(*i as u64),
            other => panic!("{other:?}"),
        })
        .collect();
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    register(&db)?;
    let mut broken = 0;
    break_vertex_tables(dir.path(), &mut broken);
    assert!(broken > 0, "no vertex table found");
    let tx = as_user(&db, "barred").tx().await?;
    let r = tx
        .bulk_insert_edges("LOOSE", vec![(ids[0], ids[2], Default::default())])
        .await;
    assert!(r.is_err(), "the edge was accepted");
    tx.rollback();
    Ok(())
}
