// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What authorization cannot tell is refused, not skipped.
//!
//! A stored projection records what it was built from, and whoever uses it is
//! judged by that record. The record came from the text of the projection's
//! queries, so a label the text does not show (a computed one, one another
//! projection or a procedure read) was missing from it, and a principal barred
//! from `Secret` read it through the projection. The same class: a call that
//! runs on another thread than the statement lost its principal and was
//! judged as the anonymous one, and a write to an edge between vertices of
//! unknown labels named none.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_not_known)'

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::traits::procedure::{
    GraphReads, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::authz_reroute::{as_user, is_denied, store};

const DOCS: &str = "MATCH (d:Doc) RETURN id(d) AS id";
const LIKES: &str = "MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, id(b) AS target";

/// Returns the id of the one `Secret`, which its implementation read.
struct Finds {
    id: i64,
    signature: ProcedureSignature,
}

impl ProcedurePlugin for Finds {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        _args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let schema = Arc::new(Schema::new(self.signature.yields.clone()));
        let id = Arc::new(Int64Array::from(vec![self.id])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![id])
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

/// Registers `t.finds`, whose signature says `reads` of what it read.
async fn register_finds(db: &Uni, reads: GraphReads) -> Result<()> {
    let id = db
        .session()
        .query("MATCH (s:Secret) RETURN id(s) AS id")
        .await?
        .rows()[0]
        .get::<i64>("id")?;
    let signature = ProcedureSignature {
        args: vec![],
        yields: vec![Field::new("id", ArrowType::Int64, false)],
        reads,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: String::new(),
    };
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("finds"), &caps, db.plugin_registry());
    r.procedure(
        QName::new("finds", "secret"),
        signature.clone(),
        Arc::new(Finds { id, signature }),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

fn queries(node: &str, edge: &str) -> Value {
    Value::Map(HashMap::from([
        ("nodeQuery".to_owned(), Value::from(node)),
        ("edgeQuery".to_owned(), Value::from(edge)),
    ]))
}

async fn project(s: &Session, name: &str, graph_ref: Value) -> uni_db::Result<usize> {
    s.query_with("CALL uni.graph.project($name, $ref, {}) YIELD name RETURN name")
        .param("name", name)
        .param("ref", graph_ref)
        .fetch_all()
        .await
        .map(|r| r.len())
}

/// Every use of the projection `name` by `s`; `seed` is a vertex in it.
async fn uses(s: &Session, name: &str, seed: i64) -> Vec<(&'static str, uni_db::Result<usize>)> {
    let mut results = Vec::new();
    for (how, cypher) in [
        (
            "algorithm",
            "CALL uni.algo.wcc({name: '{}'}, {}) YIELD nodeId RETURN nodeId",
        ),
        (
            "provider",
            "CALL uni.algo.gcpagerank({seed}, 0.85, {name: '{}'}) YIELD nodeId RETURN nodeId",
        ),
        (
            "exists",
            "CALL uni.graph.exists('{}') YIELD exists RETURN exists",
        ),
    ] {
        let cypher = cypher
            .replacen("{}", name, 1)
            .replace("{seed}", &seed.to_string());
        results.push((how, s.query(&cypher).await.map(|r| r.len())));
    }
    results
}

/// A projection whose queries read `Secret` in a way their text does not show
/// is kept from a principal barred from `Secret`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_not_known_projection_record() -> Result<()> {
    let db = store().await?;
    register_finds(&db, GraphReads::Unlisted).await?;
    let owner = as_user(db.session(), "owner");
    owner
        .run(
            "CALL uni.plugin.declareProcedure('t.near', \
             'MATCH (s:Secret) RETURN s.t AS t', 'READ', '[]', '[]')",
        )
        .await?;
    project(
        &owner,
        "inner",
        queries("MATCH (s:Secret) RETURN id(s) AS id", LIKES),
    )
    .await?;

    let inner_wcc = "CALL uni.algo.wcc({nodeQuery: 'MATCH (s:Secret) RETURN id(s) AS id', \
                     edgeQuery: 'MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, \
                     id(b) AS target'}, {}) YIELD nodeId RETURN nodeId AS id";
    let hidden = [
        (
            "computed",
            "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid AS id",
            LIKES,
        ),
        (
            "variable",
            "WITH 'Secret' AS l CALL uni.vector.query(l, 'v', [1.0, 0.0], 5) YIELD vid \
             RETURN vid AS id",
            LIKES,
        ),
        (
            "edge_query",
            DOCS,
            "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid \
             RETURN vid AS source, vid AS target",
        ),
        (
            "subquery",
            "MATCH (d:Doc) WHERE EXISTS { CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) \
             YIELD vid RETURN vid } RETURN id(d) AS id",
            LIKES,
        ),
        (
            "stored_projection",
            "CALL uni.algo.wcc({name: 'inner'}, {}) YIELD nodeId RETURN nodeId AS id",
            LIKES,
        ),
        ("inline_projection", inner_wcc, LIKES),
        (
            "rerouted",
            "CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid AS id",
            LIKES,
        ),
        (
            "declared",
            "MATCH (d:Doc) CALL t.near() YIELD row_json RETURN DISTINCT id(d) AS id",
            LIKES,
        ),
        ("plugin", "CALL finds.secret() YIELD id RETURN id", LIKES),
    ];
    for (name, node, edge) in hidden {
        assert_eq!(
            project(&owner, name, queries(node, edge)).await?,
            1,
            "{name}"
        );
    }
    // What the text shows in full stays usable.
    let open = [
        ("open", DOCS, LIKES),
        (
            "open_call",
            "CALL uni.vector.query('Doc', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid AS id",
            LIKES,
        ),
        (
            "open_nested",
            "CALL uni.algo.wcc(['Doc'], ['LIKES']) YIELD nodeId RETURN nodeId AS id",
            LIKES,
        ),
        (
            "open_inline",
            "CALL uni.algo.wcc({nodeQuery: 'MATCH (d:Doc) RETURN id(d) AS id', \
             edgeQuery: 'MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, \
             id(b) AS target'}, {}) YIELD nodeId RETURN nodeId AS id",
            LIKES,
        ),
    ];
    for (name, node, edge) in open {
        assert_eq!(
            project(&owner, name, queries(node, edge)).await?,
            1,
            "{name}"
        );
    }

    let barred = as_user(db.session(), "barred");
    let seed = |name: &'static str| {
        let q = format!("CALL uni.algo.wcc({{name: '{name}'}}, {{}}) YIELD nodeId RETURN nodeId");
        let owner = owner.clone();
        async move { anyhow::Ok(owner.query(&q).await?.rows()[0].get::<i64>("nodeId")?) }
    };
    let mut wrong = Vec::new();
    for (name, ..) in hidden {
        let seed = seed(name).await?;
        for (how, r) in uses(&barred, name, seed).await {
            if !is_denied(&r) {
                wrong.push(format!("{name} by {how}: {r:?}"));
            }
        }
        for (how, r) in uses(&owner, name, seed).await {
            if r.is_err() {
                wrong.push(format!("owner refused: {name} by {how}: {r:?}"));
            }
        }
    }
    for (name, ..) in open {
        let seed = seed(name).await?;
        for (how, r) in uses(&barred, name, seed).await {
            if r.is_err() {
                wrong.push(format!("refused: {name} by {how}: {r:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// Replaces the projection `p` by one of `Secret` while a call that uses it is
/// judged, which has the path `CALL <procedure>`.
struct Swap {
    owner: Session,
    armed: AtomicBool,
}

impl AuthzPolicy for Swap {
    fn check(&self, p: &Principal, _: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        if p.id == "barred"
            && r.path.starts_with("CALL ")
            && !r.path.contains('(')
            && self.armed.swap(false, Ordering::SeqCst)
        {
            let owner = self.owner.clone();
            let runtime = tokio::runtime::Handle::current();
            std::thread::spawn(move || {
                runtime.block_on(async {
                    owner
                        .query("CALL uni.graph.drop('p') YIELD dropped RETURN dropped")
                        .await?;
                    project(
                        &owner,
                        "p",
                        queries("MATCH (s:Secret) RETURN id(s) AS id", LIKES),
                    )
                    .await
                })
            })
            .join()
            .expect("the swap does not panic")
            .map_err(|e| AuthzError(e.to_string()))?;
        }
        Ok(Decision::Allow)
    }
}

/// The projection an algorithm runs over is the one that was judged, though
/// another takes its name in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_not_known_projection_replaced_while_judged() -> Result<()> {
    let db = store().await?;
    let owner = as_user(db.session(), "owner");
    let swap = Arc::new(Swap {
        owner: owner.clone(),
        armed: AtomicBool::new(false),
    });
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("swap"), &caps, db.plugin_registry());
    r.authz_policy(swap.clone())?;
    r.commit_to_registry()?;
    let barred = as_user(db.session(), "barred");
    for cypher in [
        "CALL uni.algo.wcc({name: 'p'}, {}) YIELD nodeId RETURN nodeId",
        "CALL uni.algo.gcpagerank(0, 0.85, {name: 'p'}) YIELD nodeId RETURN nodeId",
    ] {
        project(&owner, "p", queries(DOCS, LIKES)).await?;
        assert_eq!(barred.query(cypher).await?.len(), 1, "{cypher}");
        swap.armed.store(true, Ordering::SeqCst);
        let r = barred.query(cypher).await;
        assert!(!swap.armed.load(Ordering::SeqCst), "no swap: {cypher}");
        assert!(is_denied(&r), "{cypher}: {r:?}");
        owner
            .query("CALL uni.graph.drop('p') YIELD dropped RETURN dropped")
            .await?;
    }
    Ok(())
}

/// A call is judged for the statement's principal on whatever thread it runs:
/// subquery expressions and repartitioned inputs run on others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_not_known_principal_on_another_thread() -> Result<()> {
    let db = store().await?;
    let call = "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid";
    let statements = [
        format!("MATCH (d:Doc) WHERE EXISTS {{ {call} RETURN vid }} RETURN d.t"),
        format!("MATCH (d:Doc) RETURN COUNT {{ {call} RETURN vid }} AS n"),
        format!("MATCH (d:Doc) RETURN COLLECT {{ {call} RETURN vid }} AS n"),
        format!(
            "MATCH (d:Doc) RETURN [(d)-[:LIKES*0..1]->(x:Doc) WHERE EXISTS {{ {call} RETURN vid }} | x.t] AS n"
        ),
        format!(
            "MATCH (d:Doc) WHERE EXISTS {{ MATCH (e:Doc) WHERE EXISTS {{ {call} RETURN vid }} RETURN e }} RETURN d.t"
        ),
        format!("{call} RETURN vid % 7 AS k, count(*) AS n"),
        format!("{call} RETURN DISTINCT vid"),
        format!("{call} WITH vid, count(*) AS n RETURN n, count(*) AS m ORDER BY n"),
        format!("{call} MATCH (d:Doc) WHERE id(d) <> vid RETURN d.t, count(*) AS n"),
        format!("{call} RETURN vid UNION {call} RETURN vid"),
        format!(
            "CALL {{ {call} RETURN vid }} RETURN vid UNION CALL {{ {call} RETURN vid }} RETURN vid"
        ),
        format!(
            "MATCH (d:Doc) CALL {{ WITH d {call} RETURN vid }} RETURN vid \
             UNION MATCH (d:Doc) CALL {{ WITH d {call} RETURN vid }} RETURN vid"
        ),
        format!(
            "MATCH (d:Doc) WHERE EXISTS {{ {call} RETURN vid }} RETURN d.t AS t \
             UNION MATCH (d:Doc) WHERE EXISTS {{ {call} RETURN vid }} RETURN d.t AS t"
        ),
        "MATCH (d:Doc) WITH d.t AS t, count(*) AS n CALL uni.vector.query('Sec' + 'ret', 'v', \
         [1.0, 0.0], 5) YIELD vid RETURN t, vid, count(*) AS m"
            .to_owned(),
    ];
    let owner = as_user(db.session(), "owner");
    let barred = as_user(db.session(), "barred");
    let mut wrong = Vec::new();
    for cypher in &statements {
        if let Err(e) = owner.query(cypher).await {
            wrong.push(format!("owner refused: {cypher}: {e:?}"));
        }
        let results = [
            ("query", barred.query(cypher).await.map(|r| r.len())),
            (
                "cursor",
                async {
                    let c = barred.query_with(cypher).cursor().await?;
                    Ok(c.collect_remaining().await?.len())
                }
                .await,
            ),
        ];
        for (how, r) in results {
            if !is_denied(&r) {
                wrong.push(format!("{how} {cypher}: {r:?}"));
            }
        }
    }
    let count = format!("toString(COUNT {{ {call} RETURN vid }})");
    for cypher in [
        format!("CREATE (c:Doc {{t: {count}}}) RETURN c.t AS t"),
        format!(
            "CREATE (c:Doc {{t: {count}}}) RETURN c.t AS t \
             UNION CREATE (c:Doc {{t: {count}}}) RETURN c.t AS t"
        ),
        format!(
            "MERGE (c:Doc {{t: {count}}}) RETURN c.t AS t \
             UNION MERGE (c:Doc {{t: {count}}}) RETURN c.t AS t"
        ),
        format!(
            "MATCH (d:Doc) SET d.t = {count} RETURN d.t AS t \
             UNION MATCH (d:Doc) SET d.t = {count} RETURN d.t AS t"
        ),
    ] {
        let tx = barred.tx().await?;
        let r = tx.query(&cypher).await.map(|r| r.len());
        if !is_denied(&r) {
            wrong.push(format!("transaction {cypher}: {r:?}"));
        }
        tx.rollback();
        let tx = owner.tx().await?;
        if let Err(e) = tx.query(&cypher).await {
            wrong.push(format!("owner refused: {cypher}: {e:?}"));
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A trigger's action runs later, for nobody in particular, so what its text
/// does not show is refused to who declares it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_not_known_trigger_action() -> Result<()> {
    let db = store().await?;
    let barred = as_user(db.session(), "barred");
    let declare = |name: &str, label: &str| {
        format!(
            "CALL uni.plugin.declareTrigger('t.{name}', 'CREATE ON :Doc', \
             'WITH {label} AS l CALL uni.vector.query(l, \"v\", [1.0, 0.0], 5) YIELD vid \
             CREATE (:Copy {{t: toString(vid)}})') YIELD registered RETURN registered"
        )
    };
    let r = barred.run(declare("copy", "\"Secret\"")).await;
    let ran = !is_denied(&r);
    barred.run("CREATE (:Doc {t: 'fires'})").await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let copied = db
        .session()
        .query("MATCH (c:Copy) RETURN count(c) AS n")
        .await?
        .rows()[0]
        .get::<i64>("n")?;
    assert!(!ran && copied == 0, "declared: {ran}, copied {copied}");
    // A `WHEN` predicate sees the event, not the graph.
    let r = barred
        .run(
            "CALL uni.plugin.declareTrigger('t.when', \
             'CREATE ON :Doc WHEN EXISTS { MATCH (s:Secret) RETURN s }', 'CREATE (:Copy)') \
             YIELD registered RETURN registered",
        )
        .await;
    assert!(r.is_err(), "a WHEN predicate read the graph");
    // An action whose text shows everything is still accepted.
    barred
        .run(
            "CALL uni.plugin.declareTrigger('t.ok', 'CREATE ON :Doc', 'CREATE (:Copy)') \
             YIELD registered RETURN registered",
        )
        .await?;
    Ok(())
}

/// A load of edges between vertices whose labels are not known is a write to
/// vertices of any label, as the same write in Cypher is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_not_known_endpoint_labels() -> Result<()> {
    let db = store().await?;
    db.schema().edge_type("LOOSE", &[], &[]).apply().await?;
    db.session().run("CREATE ({t: 'bare'})").await?;
    let id = db
        .session()
        .query("MATCH (n) WHERE n.t = 'bare' RETURN id(n) AS id")
        .await?
        .rows()[0]
        .get::<i64>("id")? as u64;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("edges.csv");
    let mut wrong = Vec::new();
    // One vertex without a label, one that does not exist.
    for vid in [id, 1_000_000] {
        let v = uni_common::core::id::Vid::new(vid);
        let tx = as_user(db.session(), "barred").tx().await?;
        let r = tx
            .bulk_insert_edges("LOOSE", vec![(v, v, Default::default())])
            .await;
        if !is_denied(&r) {
            wrong.push(format!("bulk_insert_edges {vid}: {:?}", r.map(|_| ())));
        }
        let mut bulk = tx.bulk_writer().build()?;
        let r = bulk
            .insert_edges(
                "LOOSE",
                vec![uni_db::EdgeData::new(v, v, Default::default())],
            )
            .await
            .map_err(|e| {
                e.downcast::<uni_db::UniError>()
                    .unwrap_or_else(uni_db::UniError::Internal)
            });
        if !is_denied(&r) {
            wrong.push(format!("bulk_writer {vid}: {:?}", r.map(|_| ())));
        }
        bulk.abort().await?;
        let r = tx
            .update_vertex_properties("Doc", v, Default::default())
            .await;
        if !is_denied(&r) {
            wrong.push(format!("update {vid}: {:?}", r.map(|_| ())));
        }
        tx.rollback();
        std::fs::write(&file, format!("_src,_dst\n{vid},{vid}\n"))?;
        let r = as_user(db.session(), "barred")
            .run(&format!(
                "COPY LOOSE FROM '{}'",
                crate::paths::slashed(&file)
            ))
            .await;
        if !is_denied(&r) {
            wrong.push(format!("COPY {vid}: {:?}", r.map(|_| ())));
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}
