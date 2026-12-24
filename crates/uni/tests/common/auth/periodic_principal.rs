// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.periodic.submit` and `uni.periodic.iterate` run their statements as
//! the caller.
//!
//! Both procedures run Cypher passed to them as strings, in sessions of
//! their own. Those sessions carried no principal, so a policy judged the
//! inner statements as the anonymous principal: a caller denied a write
//! could make it through either procedure, since the outer `CALL` names no
//! label. The inner statements now run under the caller's principal (and
//! its session-scoped plugins and remaining deadline), so the policy sees
//! the caller for every statement the procedure runs.
//!
//! The procedures run Cypher on the host through `block_in_place`, so every
//! test uses the multi-thread runtime.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(periodic_principal)'

// Rust guideline compliant

use std::sync::{Arc, Mutex};

use anyhow::Result;
use uni_db::{Session, Uni, UniError};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Denies `mallory` any write touching the `Secret` label; allows the rest.
/// Records the principal of every write it judges that names `Secret`.
#[derive(Default)]
struct NoSecretWritesForMallory {
    judged: Mutex<Vec<String>>,
}

impl AuthzPolicy for NoSecretWritesForMallory {
    fn check(
        &self,
        principal: &Principal,
        action: &Action,
        resource: &Resource,
    ) -> Result<Decision, AuthzError> {
        let secret = resource.labels.iter().any(|l| l == "Secret");
        if action.verb == "write" && secret {
            self.judged
                .lock()
                .expect("policy log")
                .push(principal.id.clone());
            if principal.id == "mallory" {
                return Ok(Decision::Deny {
                    reason: "mallory may not write Secret".to_owned(),
                });
            }
        }
        Ok(Decision::Allow)
    }
}

async fn setup() -> Result<(Uni, Arc<NoSecretWritesForMallory>)> {
    let db = Uni::in_memory().build().await?;
    let policy = Arc::new(NoSecretWritesForMallory::default());
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(
        PluginId::new("test-no-secret-writes"),
        &caps,
        db.plugin_registry(),
    );
    r.authz_policy(policy.clone() as Arc<dyn AuthzPolicy>)?;
    r.commit_to_registry()?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("UNWIND range(1, 3) AS i CREATE (:Item {id: i})")
        .await?;
    tx.commit().await?;
    Ok((db, policy))
}

fn as_user(db: &Uni, id: &str) -> Session {
    db.session().with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::default(),
    }))
}

async fn secrets(db: &Uni) -> Result<i64> {
    Ok(db
        .session()
        .query("MATCH (s:Secret) RETURN count(s) AS c")
        .await?
        .rows()[0]
        .get::<i64>("c")?)
}

fn assert_denied<T: std::fmt::Debug>(r: std::result::Result<T, UniError>, how: &str) {
    match r {
        Err(e) => assert!(
            e.to_string().contains("mallory may not write Secret"),
            "{how}: expected the policy's denial, got {e}"
        ),
        Ok(v) => panic!("{how}: expected the policy's denial, got Ok({v:?})"),
    }
}

const SUBMIT: &str = "CALL uni.periodic.submit('CREATE (:Secret {by: 1})') YIELD submitted \
                      RETURN submitted";
const ITERATE: &str = "CALL uni.periodic.iterate('MATCH (i:Item) RETURN i.id AS id', \
                       'CREATE (:Secret {id: id})', '{\"batchSize\": 2}') \
                       YIELD batches RETURN batches";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_principal_submit_runs_as_the_caller() -> Result<()> {
    let (db, policy) = setup().await?;
    // Control: the same write, issued directly, is denied.
    assert_denied(
        as_user(&db, "mallory").run("CREATE (:Secret)").await,
        "direct write",
    );
    assert_denied(
        as_user(&db, "mallory").run(SUBMIT).await,
        "uni.periodic.submit as mallory",
    );
    assert_eq!(secrets(&db).await?, 0, "nothing written for mallory");

    policy.judged.lock().expect("log").clear();
    as_user(&db, "alice").run(SUBMIT).await?;
    assert_eq!(secrets(&db).await?, 1);
    assert_eq!(
        *policy.judged.lock().expect("log"),
        vec!["alice".to_owned()],
        "the inner statement is judged as the caller"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_principal_iterate_runs_as_the_caller() -> Result<()> {
    let (db, policy) = setup().await?;
    assert_denied(
        as_user(&db, "mallory").run(ITERATE).await,
        "uni.periodic.iterate as mallory",
    );
    assert_eq!(secrets(&db).await?, 0, "no batch committed for mallory");

    policy.judged.lock().expect("log").clear();
    let rows = as_user(&db, "alice").run(ITERATE).await?;
    assert_eq!(rows.rows()[0].get::<i64>("batches")?, 2);
    assert_eq!(secrets(&db).await?, 3);
    assert_eq!(
        *policy.judged.lock().expect("log"),
        vec!["alice".to_owned(), "alice".to_owned()],
        "every batch is judged as the caller"
    );
    Ok(())
}

/// A policy that denies reads denies the driver query too: the driver runs
/// as the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_principal_iterate_driver_runs_as_the_caller() -> Result<()> {
    struct NoReadsForEve;
    impl AuthzPolicy for NoReadsForEve {
        fn check(
            &self,
            principal: &Principal,
            action: &Action,
            _resource: &Resource,
        ) -> Result<Decision, AuthzError> {
            if principal.id == "eve" && action.verb == "read" {
                return Ok(Decision::Deny {
                    reason: "eve may not read".to_owned(),
                });
            }
            Ok(Decision::Allow)
        }
    }
    let (db, _) = setup().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("test-no-reads"), &caps, db.plugin_registry());
    r.authz_policy(Arc::new(NoReadsForEve))?;
    r.commit_to_registry()?;
    let iterate = "CALL uni.periodic.iterate('MATCH (i:Item) RETURN i.id AS id', \
                   'CREATE (:Copy {id: id})', '{}') YIELD batches RETURN batches";
    match as_user(&db, "eve").run(iterate).await {
        Err(e) => assert!(
            e.to_string().contains("eve may not read"),
            "expected the read denial, got {e}"
        ),
        Ok(v) => panic!("eve's driver query read Items: {v:?}"),
    }
    let copies = db
        .session()
        .query("MATCH (c:Copy) RETURN count(c) AS c")
        .await?
        .rows()[0]
        .get::<i64>("c")?;
    assert_eq!(copies, 0);
    Ok(())
}

/// The nodes of a driver column are judged by the labels they have in common,
/// as a match of them by those labels is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_principal_iterate_judges_driver_nodes_by_label() -> Result<()> {
    let (db, _) = setup().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Secret {n: 0})").await?;
    tx.commit().await?;
    let iterate = |driver: &str, mutating: &str| {
        format!(
            "CALL uni.periodic.iterate('{driver}', '{mutating}', '{{}}') YIELD batches, total \
             RETURN batches, total"
        )
    };
    let mallory = as_user(&db, "mallory");
    let rows = mallory
        .run(iterate("MATCH (i:Item) RETURN i", "SET i.seen = true").as_str())
        .await?;
    assert_eq!(rows.rows()[0].get::<i64>("total")?, 3);
    let seen = db
        .session()
        .query("MATCH (i:Item) WHERE i.seen RETURN count(i) AS c")
        .await?;
    assert_eq!(seen.rows()[0].get::<i64>("c")?, 3);
    assert_denied(
        mallory
            .run(iterate("MATCH (s:Secret) RETURN s", "SET s.n = 1").as_str())
            .await,
        "nodes of `Secret`",
    );
    let changed = db
        .session()
        .query("MATCH (s:Secret) WHERE s.n = 1 RETURN count(s) AS c")
        .await?;
    assert_eq!(changed.rows()[0].get::<i64>("c")?, 0);
    Ok(())
}

/// A batch names the driver's columns, and the types and labels of its
/// elements. A backquote in one of them stays part of the name.
///
/// Labels are named only where a policy judges the batch, hence the policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_principal_iterate_quotes_names_that_hold_a_backquote() -> Result<()> {
    let (db, _policy) = setup().await?;
    // Each name would end its quoting early and add a write of its own.
    let label = "`L``) CREATE (:Injected) //`";
    // A type holds no space and no slash, so this one goes on to a valid end.
    let edge_type = "`T``]->()CREATE(:Injected)WITH*MATCH()-[:``x`";
    let column = "`c`` CREATE (:Injected) //`";
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "CREATE (:{label} {{id: 1}})-[:{edge_type} {{id: 2}}]->(:{label} {{id: 3}})"
    ))
    .await?;
    tx.commit().await?;

    let count = async |cypher: String| -> Result<i64> {
        Ok(db.session().query(&cypher).await?.rows()[0].get::<i64>("c")?)
    };
    let nodes = count("MATCH (n) RETURN count(n) AS c".to_owned()).await?;
    let alice = as_user(&db, "alice");
    for (driver, rows) in [
        (format!("MATCH (n:{label}) RETURN n AS {column}"), 2),
        (
            format!("MATCH ()-[r:{edge_type}]->() RETURN r AS {column}"),
            1,
        ),
        // A batch without elements binds its columns in another statement.
        (
            format!("MATCH (n:{label}) RETURN {{x: n.id}} AS {column}"),
            2,
        ),
    ] {
        let is_value = driver.contains("{x:");
        let action = if is_value {
            format!("MATCH (n:{label}) WHERE n.id = {column}.x SET n.seen = 7")
        } else {
            format!("SET {column}.seen = 1")
        };
        let result = alice
            .run(format!(
                "CALL uni.periodic.iterate('{driver}', '{action}', '{{}}') YIELD total \
                 RETURN total"
            ))
            .await?;
        assert_eq!(result.rows()[0].get::<i64>("total")?, rows, "{driver}");
        let seen = if is_value { 7 } else { 1 };
        let written = if driver.contains("[r:") {
            format!("MATCH ()-[r:{edge_type}]->() WHERE r.seen = {seen} RETURN count(r) AS c")
        } else {
            format!("MATCH (n:{label}) WHERE n.seen = {seen} RETURN count(n) AS c")
        };
        assert_eq!(count(written).await?, rows, "{driver}");
    }
    assert_eq!(
        count("MATCH (n) RETURN count(n) AS c".to_owned()).await?,
        nodes,
        "a name added a statement of its own"
    );
    Ok(())
}
