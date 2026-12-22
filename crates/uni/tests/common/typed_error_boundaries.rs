// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A typed error raised inside the engine reaches the caller as the same
//! `UniError` variant, whatever boundary it crosses on the way.
//!
//! The executor, the plugin host and the Locy runtime used to carry an inner
//! error to the caller as text: `UniInnerCypherExecutor` (the statements
//! `uni.periodic.*` run) returned `String`, the plugin `FnError` held only a
//! message, procedure calls wrapped the error in `format!`, and a Locy
//! command's error became `LocyError::ExecutorError { message }`. The API
//! then re-parsed the text with per-variant message classifiers, which knew
//! only the variants whose display carried a parseable tag. Every other
//! variant (`AuthorizationDenied` among them) arrived as `UniError::Query`,
//! and an `InvalidArgument` that had crossed one API boundary already (inside
//! `uni.periodic.iterate`) lost its tag and arrived as `Query` too.
//!
//! The inner error now travels as the source of the error that carries it,
//! and the API takes the variant from there.
//!
//! The procedures run Cypher on the host through `block_in_place`, so the
//! tests use the multi-thread runtime.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(typed_error_boundaries)'

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniError};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Denies `mallory` writes touching `Secret` and `eve` reads touching `Item`.
struct Policy;

const MALLORY_REASON: &str = "mallory may not write Secret";
const EVE_REASON: &str = "eve may not read Item";

impl AuthzPolicy for Policy {
    fn check(
        &self,
        principal: &Principal,
        action: &Action,
        resource: &Resource,
    ) -> Result<Decision, AuthzError> {
        if principal.id == "mallory"
            && action.verb == "write"
            && resource.labels.iter().any(|l| l == "Secret")
        {
            return Ok(Decision::Deny {
                reason: MALLORY_REASON.to_owned(),
            });
        }
        if principal.id == "eve"
            && action.verb == "read"
            && resource.labels.iter().any(|l| l == "Item")
        {
            return Ok(Decision::Deny {
                reason: EVE_REASON.to_owned(),
            });
        }
        Ok(Decision::Allow)
    }
}

const NATIVE: &str = "{nodeLabels: ['N'], edgeTypes: ['E']}";

/// A database with the policy, three `Item`s, a `Person` label whose `name`
/// is `NOT NULL`, and a small `N`/`E` graph for `uni.algo.*`.
async fn open() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(
        PluginId::new("test-typed-errors"),
        &caps,
        db.plugin_registry(),
    );
    r.authz_policy(Arc::new(Policy) as Arc<dyn AuthzPolicy>)?;
    r.commit_to_registry()?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .label("N")
        .property("name", DataType::String)
        .edge_type("E", &["N"], &["N"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "UNWIND range(1, 3) AS i CREATE (:Item {id: i}) \
         WITH count(*) AS c \
         CREATE (a:N {name: 'a'})-[:E]->(b:N {name: 'b'})",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

fn as_user(db: &Uni, id: &str) -> Session {
    db.session().with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::default(),
    }))
}

/// Runs a write statement in a transaction of `session` and returns its error.
async fn write_error(session: &Session, cypher: &str) -> UniError {
    let tx = match session.tx().await {
        Ok(tx) => tx,
        Err(e) => return e,
    };
    match tx.execute(cypher).await {
        Err(e) => e,
        Ok(r) => panic!("{cypher}: expected an error, got {r:?}"),
    }
}

fn iterate(driver: &str, batch: &str) -> String {
    format!(
        "CALL uni.periodic.iterate('{driver}', '{batch}', '{{\"batchSize\": 2}}') \
         YIELD batches RETURN batches"
    )
}

fn submit(statement: &str) -> String {
    format!("CALL uni.periodic.submit('{statement}') YIELD submitted RETURN submitted")
}

fn assert_denied(err: UniError, reason: &str, how: &str) {
    match err {
        UniError::AuthorizationDenied { reason: got } => {
            assert_eq!(got, reason, "{how}: the policy's reason");
        }
        other => panic!("{how}: expected UniError::AuthorizationDenied, got {other:?}"),
    }
}

/// The `NOT NULL` violation the direct path raises, for comparison.
async fn direct_not_null_message(db: &Uni) -> String {
    match write_error(&db.session(), "CREATE (:Person {age: 1})").await {
        UniError::Constraint { message } => message,
        other => panic!("control: expected UniError::Constraint, got {other:?}"),
    }
}

/// The `InvalidArgument` the direct path raises for an unknown algorithm
/// option, for comparison.
async fn direct_invalid_option(db: &Uni) -> (String, String) {
    let cypher = format!(
        "CALL uni.algo.pageRank({NATIVE}, {{dampingFactr: 0.5}}) YIELD nodeId RETURN nodeId"
    );
    match db.session().query(&cypher).await {
        Err(UniError::InvalidArgument { arg, message }) => (arg, message),
        other => panic!("control: expected UniError::InvalidArgument, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_periodic_submit_keeps_authorization_denied() -> Result<()> {
    let db = open().await?;
    let mallory = as_user(&db, "mallory");
    assert_denied(
        write_error(&mallory, "CREATE (:Secret)").await,
        MALLORY_REASON,
        "control: the direct write",
    );
    let err = match mallory.run(&submit("CREATE (:Secret)")).await {
        Err(e) => e,
        Ok(r) => panic!("uni.periodic.submit as mallory: expected a denial, got {r:?}"),
    };
    assert_denied(err, MALLORY_REASON, "uni.periodic.submit");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_periodic_iterate_keeps_authorization_denied() -> Result<()> {
    let db = open().await?;
    let err = match as_user(&db, "mallory")
        .run(&iterate(
            "MATCH (i:Item) RETURN i.id AS id",
            "CREATE (:Secret {id: id})",
        ))
        .await
    {
        Err(e) => e,
        Ok(r) => panic!("uni.periodic.iterate as mallory: expected a denial, got {r:?}"),
    };
    assert_denied(err, MALLORY_REASON, "uni.periodic.iterate batch");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_periodic_iterate_driver_keeps_authorization_denied() -> Result<()> {
    let db = open().await?;
    // The outer `CALL` names no label, so eve may run it; the driver, which
    // reads `Item`, is the denied statement.
    let err = match as_user(&db, "eve")
        .run(&iterate(
            "MATCH (i:Item) RETURN i.id AS id",
            "CREATE (:Copy {id: id})",
        ))
        .await
    {
        Err(e) => e,
        Ok(r) => panic!("uni.periodic.iterate as eve: expected a denial, got {r:?}"),
    };
    assert_denied(err, EVE_REASON, "uni.periodic.iterate driver");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_periodic_iterate_keeps_constraint_violation() -> Result<()> {
    let db = open().await?;
    let direct = direct_not_null_message(&db).await;
    let err = match db
        .session()
        .run(&iterate(
            "MATCH (i:Item) RETURN i.id AS id",
            "CREATE (:Person {age: id})",
        ))
        .await
    {
        Err(e) => e,
        Ok(r) => panic!("uni.periodic.iterate: expected a NOT NULL violation, got {r:?}"),
    };
    match err {
        UniError::Constraint { message } => assert_eq!(message, direct),
        other => panic!("uni.periodic.iterate batch: expected UniError::Constraint, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_periodic_iterate_keeps_invalid_argument() -> Result<()> {
    let db = open().await?;
    let (direct_arg, direct_message) = direct_invalid_option(&db).await;
    // Double quotes inside: the batch statement is itself a single-quoted
    // string literal of the outer call.
    let batch = "CALL uni.algo.pageRank({nodeLabels: [\"N\"], edgeTypes: [\"E\"]}, \
                 {dampingFactr: 0.5}) YIELD nodeId CREATE (:Seen {id: id, node: nodeId})";
    let err = match db
        .session()
        .run(&iterate("MATCH (i:Item) RETURN i.id AS id", batch))
        .await
    {
        Err(e) => e,
        Ok(r) => panic!("uni.periodic.iterate: expected the option refusal, got {r:?}"),
    };
    match err {
        UniError::InvalidArgument { arg, message } => {
            assert_eq!(arg, direct_arg);
            assert_eq!(message, direct_message);
        }
        other => panic!("uni.periodic.iterate batch: expected InvalidArgument, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_subquery_keeps_invalid_argument() -> Result<()> {
    let db = open().await?;
    let (direct_arg, direct_message) = direct_invalid_option(&db).await;
    let cypher = format!(
        "CALL {{ CALL uni.algo.pageRank({NATIVE}, {{dampingFactr: 0.5}}) YIELD nodeId \
         RETURN count(nodeId) AS c }} RETURN c"
    );
    match db.session().query(&cypher).await {
        Err(UniError::InvalidArgument { arg, message }) => {
            assert_eq!(arg, direct_arg);
            assert_eq!(message, direct_message);
        }
        other => panic!("CALL subquery: expected InvalidArgument, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_subquery_keeps_constraint_violation() -> Result<()> {
    let db = open().await?;
    let direct = direct_not_null_message(&db).await;
    let err = write_error(
        &db.session(),
        "UNWIND [1] AS x CALL { WITH x CREATE (:Person {age: x}) } RETURN x",
    )
    .await;
    match err {
        UniError::Constraint { message } => assert_eq!(message, direct),
        other => panic!("CALL subquery write: expected UniError::Constraint, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_locy_command_keeps_constraint_violation() -> Result<()> {
    let db = open().await?;
    let direct = direct_not_null_message(&db).await;
    let tx = db.session().tx().await?;
    let err = match tx.locy("CREATE (:Person {age: 1})").await {
        Err(e) => e,
        Ok(_) => panic!("Locy command: expected a NOT NULL violation"),
    };
    match err {
        UniError::Constraint { message } => assert_eq!(message, direct),
        other => panic!("Locy command: expected UniError::Constraint, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_error_boundaries_locy_command_keeps_invalid_argument() -> Result<()> {
    let db = open().await?;
    let (direct_arg, direct_message) = direct_invalid_option(&db).await;
    let tx = db.session().tx().await?;
    let program = format!(
        "CALL uni.algo.pageRank({NATIVE}, {{dampingFactr: 0.5}}) YIELD nodeId RETURN nodeId"
    );
    let err = match tx.locy(&program).await {
        Err(e) => e,
        Ok(_) => panic!("Locy command: expected the option refusal"),
    };
    match err {
        UniError::InvalidArgument { arg, message } => {
            assert_eq!(arg, direct_arg);
            assert_eq!(message, direct_message);
        }
        other => panic!("Locy command: expected InvalidArgument, got {other:?}"),
    }
    Ok(())
}
