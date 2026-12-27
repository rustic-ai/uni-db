// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A call is judged as the procedure that runs, whatever name it was given.
//!
//! A `ReplacementScanProvider` maps an unknown procedure name to a known one
//! while the statement is planned, after the statement was judged by the name
//! as written. That name says nothing of its arguments, yet every constant
//! argument counted as judged with the statement, so
//! `CALL alias('Secret', ..)` read a label the policy bars. The same holds
//! for a name that a session's registry and the instance's resolve
//! differently, were one judged and the other run.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_reroute)'

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_db::{DataType, Session, Uni, UniError, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::catalog::{
    CatalogTable, Replacement, ReplacementRequest, ReplacementScanProvider,
};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::traits::procedure::{
    ArgNames, GraphReads, NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin,
    ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{
    Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, PluginRegistry, QName,
};

/// Keeps `Secret`, `Outside` and `HID` from the principal `barred`.
struct Bar;

impl AuthzPolicy for Bar {
    fn check(&self, p: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        let hidden = r.labels.iter().any(|l| l == "Secret" || l == "Outside")
            || r.rel_types.iter().any(|t| t == "HID");
        Ok(if p.id == "barred" && hidden {
            Decision::Deny {
                reason: format!("{} {:?} {:?}", a.verb, r.labels, r.rel_types),
            }
        } else {
            Decision::Allow
        })
    }
}

/// Reroutes a few unknown names to procedures that read the graph.
struct Alias;

impl ReplacementScanProvider for Alias {
    fn replace(&self, request: &ReplacementRequest<'_>) -> Option<Replacement> {
        let q = match request {
            ReplacementRequest::Procedure(q) => q,
            ReplacementRequest::Label(name) if *name == "Outside" => {
                return Some(Replacement::CatalogTable(Arc::new(Outside)));
            }
            _ => return None,
        };
        let target = match q.local() {
            "vec" => "uni.vector.query",
            "vec2" => "builtin.vector.query",
            "fts" => "uni.fts.query",
            "info" => "uni.schema.labelInfo",
            "counts" => "uni.schema.labels",
            "wcc" => "uni.algo.wcc",
            "native" => "t.find",
            "changing" => "t.changing",
            _ => return None,
        };
        Some(Replacement::Procedure(
            QName::parse(target).expect("a dotted name"),
        ))
    }
}

/// A table outside the database, of one row.
#[derive(Debug)]
struct Outside;

impl CatalogTable for Outside {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(Schema::new(vec![Field::new("t", ArrowType::Utf8, true)]))
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[datafusion::logical_expr::Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        let t = Arc::new(StringArray::from(vec!["outside"])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(self.schema(), vec![t])
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

/// Returns its registry's name; its argument is, or is not, a label.
struct Find {
    from: &'static str,
    signature: ProcedureSignature,
}

impl Find {
    fn new(from: &'static str, names: ArgNames, mode: ProcedureMode) -> Self {
        let signature = ProcedureSignature {
            args: vec![NamedArgType {
                name: "what".into(),
                ty: ArgType::Primitive(ArrowType::Utf8),
                names,
                default: None,
                doc: String::new(),
            }],
            yields: vec![Field::new("ran", ArrowType::Utf8, false)],
            reads: GraphReads::Named,
            mode,
            side_effects: if mode == ProcedureMode::Read {
                uni_plugin::SideEffects::ReadOnly
            } else {
                uni_plugin::SideEffects::Writes
            },
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: String::new(),
        };
        Self { from, signature }
    }
}

impl ProcedurePlugin for Find {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        _args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let schema = Arc::new(Schema::new(self.signature.yields.clone()));
        let ran = Arc::new(StringArray::from(vec![self.from])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![ran])
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

fn register_find(registry: &Arc<PluginRegistry>, name: &str, find: Find) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Procedure, Capability::ProcedureWrites]);
    let mut r = PluginRegistrar::new(PluginId::new("t"), &caps, registry);
    r.procedure(
        QName::new("t", name),
        find.signature.clone(),
        Arc::new(find),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

pub(super) async fn store() -> Result<Uni> {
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
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .edge_type("HID", &["Secret"], &["Secret"])
        .apply()
        .await?;
    let s = db.session();
    s.run("CREATE (:Doc {t: 'open', v: [1.0, 0.0]}), (:Secret {t: 'classified', v: [1.0, 0.0]})")
        .await?;
    for label in ["Doc", "Secret"] {
        s.run(&format!(
            "CREATE FULLTEXT INDEX fts_{label} FOR (n:{label}) ON EACH [n.t]"
        ))
        .await?;
    }
    db.flush().await?;

    let caps = CapabilitySet::from_iter_of([Capability::Authz, Capability::Catalog]);
    let mut r = PluginRegistrar::new(PluginId::new("setup"), &caps, db.plugin_registry());
    r.authz_policy(Arc::new(Bar))?;
    r.replacement_scan(Arc::new(Alias))?;
    r.commit_to_registry()?;
    register_find(
        db.plugin_registry(),
        "find",
        Find::new("instance", ArgNames::Labels, ProcedureMode::Read),
    )?;
    Ok(db)
}

pub(super) fn as_user(session: Session, id: &str) -> Session {
    let session = session.with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::from_iter_of([Capability::ProcedureWrites]),
    }));
    session.set_replacement_scans(true);
    session
}

/// `cypher` through every read entry point of `s`, with `$l` bound to
/// `Secret`: the number of rows, or the error.
async fn everywhere(s: &Session, cypher: &str) -> Vec<(&'static str, uni_db::Result<usize>)> {
    let l = || ("l", Value::from("Secret"));
    let q = || s.query_with(cypher).param(l().0, l().1);
    let cursor = async { Ok(q().cursor().await?.collect_remaining().await?.len()) };
    let prepared = async {
        let p = s.prepare(cypher).await?;
        p.execute(&[l()]).await?;
        Ok(p.execute(&[l()]).await?.len())
    };
    let mut results = vec![
        ("fetch_all", q().fetch_all().await.map(|r| r.len())),
        ("again", q().fetch_all().await.map(|r| r.len())),
        ("cursor", cursor.await),
        ("profile", q().profile().await.map(|(r, _)| r.len())),
        ("prepared", prepared.await),
    ];
    if !cypher.contains('$') {
        results.push(("query", s.query(cypher).await.map(|r| r.len())));
        results.push(("query again", s.query(cypher).await.map(|r| r.len())));
    }
    results
}

pub(super) fn is_denied<T>(r: &uni_db::Result<T>) -> bool {
    matches!(r, Err(UniError::AuthorizationDenied { .. }))
}

/// Rerouted calls that reach `Secret` or `HID` by a constant or by leaving
/// the argument out.
const CONSTANT: &[&str] = &[
    "CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL fts('Secret', 't', 'classified', 5) YIELD vid RETURN vid",
    "CALL info('Secret') YIELD property RETURN property",
    "CALL counts() YIELD label RETURN label",
    "CALL counts()",
    "CALL wcc(['Secret'], ['LIKES']) YIELD nodeId RETURN nodeId",
    "CALL wcc(['Doc'], ['HID']) YIELD nodeId RETURN nodeId",
    "CALL wcc({nodeLabels: ['Secret'], edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL wcc() YIELD nodeId RETURN nodeId",
    // Runs in the row executor when it stands alone.
    "CALL native('Secret') YIELD ran RETURN ran",
    "CALL native('Secret')",
    // Beside other clauses.
    "MATCH (d:Doc) CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "MATCH (d:Doc) CALL native('Secret') YIELD ran RETURN ran",
    "MATCH (d:Doc) CALL counts() YIELD label RETURN label",
    "CALL { CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid } RETURN vid",
    "MATCH (d:Doc) CALL { WITH d CALL native('Secret') YIELD ran RETURN ran } RETURN ran",
    "MATCH (d:Doc) RETURN id(d) AS vid UNION ALL \
     CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "MATCH (d:Doc) WHERE EXISTS { CALL counts() YIELD label RETURN label } RETURN d.t",
    "CALL uni.algo.wcc({nodeQuery: \"CALL vec('Secret', 'v', [1.0, 0.0], 5) YIELD vid \
     RETURN vid AS id\", edgeQuery: 'MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, \
     id(b) AS target'}, {}) YIELD nodeId RETURN nodeId",
];

/// Rerouted calls whose label is known only when they run.
const COMPUTED: &[&str] = &[
    "CALL vec($l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL vec('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "WITH 'Secret' AS l CALL vec(l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL native($l) YIELD ran RETURN ran",
];

/// Rerouted calls within what `barred` may read, and their row counts.
const WITHIN: &[(&str, usize)] = &[
    // Another label than `Secret`, which has no vertex.
    (
        "CALL vec('secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
        0,
    ),
    (
        "CALL vec('Doc', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
        1,
    ),
    ("CALL fts('Doc', 't', 'open', 5) YIELD vid RETURN vid", 1),
    ("CALL wcc(['Doc'], ['LIKES']) YIELD nodeId RETURN nodeId", 1),
    ("CALL native('Doc') YIELD ran RETURN ran", 1),
    ("MATCH (d:Doc) CALL native('Doc') YIELD ran RETURN ran", 1),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_is_judged_as_what_runs() -> Result<()> {
    let db = store().await?;
    let mut ran = Vec::new();
    let mut check = |how: String, r: uni_db::Result<usize>| {
        if !is_denied(&r) {
            ran.push(format!("{how}: {r:?}"));
        }
    };
    let s = as_user(db.session(), "barred");
    for c in CONSTANT.iter().chain(COMPUTED) {
        for (how, r) in everywhere(&s, c).await {
            check(format!("{how} {c}"), r);
        }
    }
    // A plan is described only to who may run it. The body of a subquery
    // expression is planned when the statement runs, so its calls are not
    // resolved here: the description must not say what they would run.
    for c in CONSTANT.iter().filter(|c| !c.contains("nodeQuery")) {
        let r = s.query_with(c).explain().await;
        if c.contains("EXISTS") {
            let shown = format!("{:?}", r?);
            assert!(!shown.contains("uni.schema.labels"), "{shown}");
        } else {
            check(format!("explain {c}"), r.map(|_| 0));
        }
    }
    let fork = s.fork("f").await?;
    let fork = as_user(fork, "barred");
    for c in &CONSTANT[..3] {
        for (how, r) in everywhere(&fork, c).await {
            check(format!("fork {how} {c}"), r);
        }
    }
    assert!(ran.is_empty(), "{} ran:\n{}", ran.len(), ran.join("\n"));
    Ok(())
}

/// A plan one principal cached is judged for the one it runs for: the
/// clones of a session share its plan cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_cached_plans() -> Result<()> {
    let db = store().await?;
    let owner = as_user(db.session(), "owner");
    let barred = as_user(owner.clone(), "barred");
    let mut ran = Vec::new();
    for c in CONSTANT {
        if let Err(e) = owner.query(c).await {
            assert!(
                !matches!(e, UniError::AuthorizationDenied { .. }),
                "owner: {c}: {e}"
            );
        }
        let r = barred.query(c).await;
        if !is_denied(&r) {
            ran.push(format!("{c}: {r:?}"));
        }
    }
    assert!(ran.is_empty(), "{} ran:\n{}", ran.len(), ran.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_within_bounds_still_runs() -> Result<()> {
    let db = store().await?;
    for user in ["barred", "owner"] {
        let s = as_user(db.session(), user);
        for (c, rows) in WITHIN {
            for (how, r) in everywhere(&s, c).await {
                assert_eq!(r.map_err(anyhow::Error::from)?, *rows, "{user}: {how} {c}");
            }
            s.query_with(c).explain().await?;
        }
    }
    // Who is not barred reads `Secret` through the same names.
    let owner = as_user(db.session(), "owner");
    assert_eq!(owner.query(CONSTANT[0]).await?.len(), 1);
    assert_eq!(owner.query(CONSTANT[4]).await?.len(), 2);
    Ok(())
}

/// A label served by a provider keeps the name the statement gives it, so a
/// policy judges it by that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_label_is_judged_by_its_name() -> Result<()> {
    let db = store().await?;
    let c = "MATCH (o:Outside) RETURN o.t";
    let owner = as_user(db.session(), "owner");
    for (how, r) in everywhere(&owner, c).await {
        assert_eq!(r?, 1, "{how}");
    }
    for s in [db.session(), owner.clone()] {
        for (how, r) in everywhere(&as_user(s, "barred"), c).await {
            assert!(is_denied(&r), "{how}: {r:?}");
        }
    }
    Ok(())
}

/// Only sessions' read paths reroute: elsewhere the name stays unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_is_off_in_transactions_and_locy() -> Result<()> {
    let db = store().await?;
    let s = as_user(db.session(), "barred");
    for c in [CONSTANT[0], CONSTANT[4], CONSTANT[10]] {
        let tx = s.tx().await?;
        assert!(tx.query(c).await.is_err(), "tx.query {c}");
        tx.rollback();
        let tx = s.tx().await?;
        let prepared = async { tx.prepare(c).await?.execute(&[]).await };
        assert!(prepared.await.is_err(), "tx.prepare {c}");
        tx.rollback();
        assert!(s.execute_with_retry(c).await.is_err(), "retry {c}");
        assert!(s.locy(c).await.is_err(), "locy {c}");
        let prepared = async { s.prepare_locy(c).await?.execute(&[]).await };
        assert!(prepared.await.is_err(), "prepare_locy {c}");
    }
    Ok(())
}

/// A name the session's registry and the instance's give different meanings
/// is judged as the session's, which is the one that runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_session_and_instance_disagree() -> Result<()> {
    for (names, denied) in [(ArgNames::Labels, true), (ArgNames::Nothing, false)] {
        let db = store().await?;
        // The other way round from the session's.
        let other = if denied {
            ArgNames::Nothing
        } else {
            ArgNames::Labels
        };
        register_find(
            db.plugin_registry(),
            "both",
            Find::new("instance", other, ProcedureMode::Read),
        )?;
        let s = as_user(db.session(), "barred");
        // Plans made before the session registers its own.
        let direct = "CALL t.both('Secret') YIELD ran RETURN ran";
        let nested = "MATCH (d:Doc) CALL t.both('Secret') YIELD ran RETURN ran";
        let mut before = Vec::new();
        for c in [direct, nested] {
            let _ = s.query(c).await;
            before.push(s.prepare(c).await?);
        }
        register_find(
            s.plugin_registry(),
            "both",
            Find::new("session", names, ProcedureMode::Read),
        )?;
        register_find(
            s.plugin_registry(),
            "find",
            Find::new("session", names, ProcedureMode::Read),
        )?;
        let mut wrong = Vec::new();
        let mut check = |how: String, r: uni_db::Result<uni_db::QueryResult>| {
            let as_expected = match &r {
                Ok(r) => !denied && r.rows()[0].value("ran") == Some(&Value::from("session")),
                Err(UniError::AuthorizationDenied { .. }) => denied,
                Err(_) => false,
            };
            if !as_expected {
                wrong.push(format!("{how}: {r:?}"));
            }
        };
        for p in &before {
            check("prepared before".to_owned(), p.execute(&[]).await);
        }
        let rerouted = "CALL native('Secret') YIELD ran RETURN ran";
        for c in [direct, nested, rerouted] {
            check(format!("query {c}"), s.query(c).await);
            check(format!("fetch_all {c}"), s.query_with(c).fetch_all().await);
            let profiled = s.query_with(c).profile().await.map(|(r, _)| r);
            check(format!("profile {c}"), profiled);
            let prepared = async { s.prepare(c).await?.execute(&[]).await };
            check(format!("prepare {c}"), prepared.await);
        }
        for c in [direct, nested] {
            let tx = s.tx().await?;
            check(format!("tx.query {c}"), tx.query(c).await);
            tx.rollback();
            let tx = s.tx().await?;
            let prepared = async { tx.prepare(c).await?.execute(&[]).await };
            check(format!("tx.prepare {c}"), prepared.await);
            tx.rollback();
            let locy = s.locy(c).await.map(drop);
            assert_eq!(is_denied(&locy), denied, "locy {c}: {locy:?}");
        }
        assert!(wrong.is_empty(), "{names:?}:\n{}", wrong.join("\n"));
    }
    Ok(())
}

/// The target of a reroute must read when the call runs, not only when it
/// was planned: a cached plan does not carry a session read into a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_reroute_target_that_starts_to_write_is_refused() -> Result<()> {
    let db = store().await?;
    let find = |mode| Find::new("instance", ArgNames::Nothing, mode);
    register_find(db.plugin_registry(), "changing", find(ProcedureMode::Read))?;
    let calls = [
        "CALL changing('x') YIELD ran RETURN ran",
        "MATCH (d:Doc) CALL changing('x') YIELD ran RETURN ran",
    ];
    // With a policy to ask, and with none.
    for user in ["owner", "barred"] {
        let s = as_user(db.session(), user);
        let mut prepared = Vec::new();
        for c in calls {
            assert_eq!(s.query(c).await?.len(), 1);
            prepared.push(s.prepare(c).await?);
        }
        register_find(s.plugin_registry(), "changing", find(ProcedureMode::Write))?;
        for (c, p) in calls.iter().zip(&prepared) {
            let r = s.query(c).await;
            assert!(r.is_err(), "{user}: cached {c}: {r:?}");
            let r = p.execute(&[]).await;
            assert!(r.is_err(), "{user}: prepared {c}: {r:?}");
        }
    }
    Ok(())
}
