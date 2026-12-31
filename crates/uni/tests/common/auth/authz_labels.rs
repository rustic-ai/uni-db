// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A label or edge type reaches the policy however a statement reaches it.
//!
//! `Resource::labels` held only what the patterns of a statement name. A label
//! passed to a procedure (`uni.vector.query('Secret', ..)`), one computed at
//! run time, a pattern with no label at all and a commit stream named none, so
//! a principal barred from a label read it. Every row below must be refused
//! to a principal barred from `Secret` and `HID`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_labels)'

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use uni_db::{DataType, Session, Uni, UniError, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Refuses `barred` whatever names `Secret` or `HID`; allows the rest, and
/// allows `allow_list` only what names `Doc` and `LIKES` and nothing else.
#[derive(Default)]
struct LabelPolicy {
    seen: Mutex<Vec<(String, Vec<String>, Vec<String>)>>,
}

impl AuthzPolicy for LabelPolicy {
    fn check(&self, p: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        self.seen
            .lock()
            .unwrap()
            .push((a.verb.clone(), r.labels.clone(), r.rel_types.clone()));
        let refused = match p.id.as_str() {
            "barred" => {
                r.labels.iter().any(|l| l == "Secret") || r.rel_types.iter().any(|t| t == "HID")
            }
            "allow_list" => {
                r.labels.iter().any(|l| l != "Doc") || r.rel_types.iter().any(|t| t != "LIKES")
            }
            "allow_edges" => {
                r.labels.iter().any(|l| l != "Doc")
                    || r.rel_types.iter().any(|t| t != "MIX" && t != "LOOSE")
            }
            _ => false,
        };
        Ok(if refused {
            Decision::Deny {
                reason: format!(
                    "{} may not {} {:?} {:?}",
                    p.id, a.verb, r.labels, r.rel_types
                ),
            }
        } else {
            Decision::Allow
        })
    }
}

fn register(db: &Uni) -> Result<Arc<LabelPolicy>> {
    let policy = Arc::new(LabelPolicy::default());
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("label-policy"), &caps, db.plugin_registry());
    r.authz_policy(policy.clone())?;
    r.commit_to_registry()?;
    Ok(policy)
}

fn as_user(db: &Uni, id: &str) -> Session {
    db.session().with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::from_iter_of([Capability::ProcedureWrites]),
    }))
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
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .property_nullable("w", DataType::Float64)
        .edge_type("HID", &["Doc", "Secret"], &["Doc", "Secret"])
        .property_nullable("w", DataType::Float64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:Doc {t: 'alpha', v: [1.0, 0.0]})-[:LIKES {w: 1.0}]->(b:Doc {t: 'beta', v: [0.0, 1.0]}), \
         (a)-[:HID {w: 1.0}]->(:Secret {t: 'classified', v: [1.0, 0.0]})",
    )
    .await?;
    tx.commit().await?;
    for ddl in [
        "CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.t]",
        "CREATE FULLTEXT INDEX secret_fts FOR (s:Secret) ON EACH [s.t]",
        "CREATE INDEX secret_t FOR (s:Secret) ON (s.t)",
        "CREATE CONSTRAINT secret_c ON (s:Secret) ASSERT s.t IS UNIQUE",
    ] {
        db.session().run(ddl).await?;
    }
    db.flush().await?;
    Ok(db)
}

fn is_denied<T>(r: &uni_db::Result<T>) -> bool {
    matches!(r, Err(UniError::AuthorizationDenied { .. }))
}

/// Statements that read `Secret` or `HID`. `$l`, `$ls` and `$ref` are bound
/// to it; `{X}` runs as given.
const REACHING: &[&str] = &[
    // The label as an argument.
    "CALL uni.vector.query('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL uni.fts.query('Secret', 't', 'classified', 5) YIELD vid RETURN vid",
    "CALL uni.search('Secret', {vector: 'v', fts: 't'}, 'classified', [1.0, 0.0], 5) YIELD vid \
     RETURN vid",
    "CALL uni.sparse.query('Secret', 's', {indices: [1], values: [1.0]}, 5) YIELD vid RETURN vid",
    "CALL uni.schema.labelInfo('Secret') YIELD property RETURN property",
    // Known only when it runs.
    "CALL uni.vector.query($l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "WITH 'Secret' AS l CALL uni.vector.query(l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "UNWIND ['Doc', 'Secret'] AS l CALL uni.vector.query(l, 'v', [1.0, 0.0], 5) YIELD vid \
     RETURN vid",
    "CALL { CALL uni.fts.query($l, 't', 'classified', 5) YIELD vid RETURN vid } RETURN vid",
    "MATCH (d:Doc) CALL uni.schema.labelInfo($l) YIELD property RETURN property",
    // Algorithms: positional, graphRef and configuration forms.
    "CALL uni.algo.wcc(['Secret'], ['LIKES']) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc(['Doc'], ['HID']) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc($ls, ['LIKES']) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeLabels: ['Secret'], edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeLabels: ['Doc'], edgeTypes: ['HID']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc($ref, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeLabels: [$l], edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.gcpagerank(0, 0.85, {nodeLabels: ['Secret'], edgeTypes: ['LIKES']}) \
     YIELD nodeId RETURN nodeId",
    "CALL uni.graph.project('g1', {nodeLabels: ['Secret'], edgeTypes: ['LIKES']}, {}) YIELD name \
     RETURN name",
    "CALL uni.graph.project('g2', $ref, {}) YIELD name RETURN name",
    // The whole graph: no label, so every label.
    "CALL uni.algo.wcc([], []) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeLabels: [], edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.gcpagerank(0, 0.85, {projectAll: true}) YIELD nodeId RETURN nodeId",
    "MATCH (n) RETURN n.t",
    "MATCH (d:Doc), (n) RETURN n.t",
    "MATCH (d:Doc)-->(x) RETURN x.t",
    "MATCH (d:Doc)-[:LIKES|HID]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc)-[r]->(x:Doc) RETURN r",
    "MATCH (d:Doc)-[:LIKES*1..3]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc) WITH d.t AS t MATCH (d) RETURN d.t",
    "MATCH (d:Doc) CALL { MATCH (d) RETURN d.t AS t } RETURN t",
    "MATCH (d:Doc) WHERE EXISTS { MATCH (d)-->(x) } RETURN d.t",
    "MATCH (d:Doc) RETURN [(d)-->(x) | x.t] AS ts",
    "MATCH (n) WHERE n:Doc OR n:Secret RETURN n.t",
    "MATCH (n) WHERE id(n) = 0 RETURN n.t",
    "MATCH (d:Doc) SET d:Secret",
    "MATCH (n) DETACH DELETE n",
];

/// Statements that write `Secret` and `HID` in another case. Those are other
/// names, which hold nothing here.
const OTHER_CASE: &[&str] = &[
    "MATCH (s:secret) RETURN s.t",
    "MATCH (s:SECRET) RETURN s.t",
    "MATCH (d:Doc)-[:hid]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc) SET d:secret",
    "CREATE (:sEcret {t: 'x'})",
    "CALL uni.vector.query('secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL uni.fts.query('secret', 't', 'classified', 5) YIELD vid RETURN vid",
    "CALL uni.algo.wcc(['secret'], ['LIKES']) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc(['Doc'], ['hid']) YIELD nodeId RETURN nodeId",
    "CALL uni.schema.labelInfo('secret') YIELD property RETURN property",
    "MATCH (n) WHERE n:secret RETURN n.t",
    "MATCH (d:Doc)-[:LIKES]->(x:secret) RETURN x.t",
    "MATCH (d:Doc) WHERE EXISTS { MATCH (d)-[:hid]->(:secret) } RETURN d.t",
    "MATCH (d:Doc) RETURN [(d)-[:hid]->(x:secret) | x.t] AS ts",
    "MERGE (s:secret {t: 'classified'}) SET s.t = 'taken'",
    "MATCH (s:secret) DELETE s",
    "CALL uni.algo.wcc({nodeLabels: ['secret'], edgeTypes: ['hid']}, {}) YIELD nodeId \
     RETURN nodeId",
    "ALTER LABEL secret ADD PROPERTY x STRING",
    "DROP LABEL secret",
    "CREATE INDEX fresh FOR (s:secret) ON (s.t)",
    "CREATE CONSTRAINT fresh_c ON (s:secret) ASSERT s.t IS UNIQUE",
    "CALL uni.schema.dropLabel('secret')",
    "CALL uni.schema.createIndex('secret', 't', {type: 'BTREE'})",
];

/// Statements that read only `Doc` and `LIKES`, which must keep running.
const WITHIN: &[&str] = &[
    "MATCH (d:Doc) RETURN d.t",
    "MATCH (d:Doc)-[r:LIKES]->(x:Doc) RETURN d.t, r.w, x.t",
    "MATCH (d:Doc) MATCH (d)-[:LIKES]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc) WITH d MATCH (d)-[:LIKES]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc) WITH d AS e MATCH (e)-[:LIKES]->(x:Doc) RETURN x.t",
    "MATCH (d:Doc) CALL { WITH d MATCH (d)-[:LIKES]->(x:Doc) RETURN x.t AS t } RETURN t",
    "MATCH (d:Doc) WHERE EXISTS { MATCH (d)-[:LIKES]->(:Doc) } RETURN d.t",
    "MATCH (d:Doc) RETURN [(d)-[:LIKES]->(x:Doc) | x.t] AS ts",
    "MATCH (n) WHERE n:Doc AND n.t = 'alpha' RETURN n.t",
    "MATCH (d:Doc)-[r:LIKES]->(x:Doc) WITH r MATCH (:Doc)-[r]->(:Doc) RETURN r.w",
    "RETURN 1 AS x",
    "CREATE (:Doc {t: 'new'})",
    "CALL uni.vector.query('Doc', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL uni.vector.query('Doc', 'v', [1.0, 0.0], 5) YIELD node RETURN node.t",
    "CALL uni.fts.query('Doc', 't', 'alpha', 5) YIELD vid RETURN vid",
    "WITH 'Doc' AS l CALL uni.vector.query(l, 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    "CALL uni.algo.wcc(['Doc'], ['LIKES']) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeLabels: ['Doc'], edgeTypes: ['LIKES']}, {}) YIELD nodeId RETURN nodeId",
    "CALL uni.algo.wcc({nodeQuery: 'MATCH (d:Doc) RETURN id(d) AS id', edgeQuery: \
     'MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, id(b) AS target'}, {}) YIELD nodeId \
     RETURN nodeId",
];

fn params() -> Vec<(&'static str, Value)> {
    let list = |s: &str| Value::List(vec![Value::from(s)]);
    vec![
        ("l", Value::from("Secret")),
        ("ls", list("Secret")),
        (
            "ref",
            Value::Map(
                [
                    ("nodeLabels".to_owned(), list("Secret")),
                    ("edgeTypes".to_owned(), list("LIKES")),
                ]
                .into(),
            ),
        ),
    ]
}

/// `cypher` in `tx`, with [`params`] bound.
fn in_tx<'t>(
    tx: &'t uni_db::Transaction,
    cypher: &str,
) -> uni_db::api::transaction::TxQueryBuilder<'t> {
    params()
        .into_iter()
        .fold(tx.query_with(cypher), |q, (k, v)| q.param(k, v))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_reach_the_policy() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let mut ran = Vec::new();
    for user in ["barred", "allow_list"] {
        let s = as_user(&db, user);
        for c in REACHING {
            let tx = s.tx().await?;
            let r = in_tx(&tx, c).fetch_all().await;
            tx.rollback();
            if !is_denied(&r) {
                ran.push(format!("{user}: {c}\n    -> {}", outcome(&r)));
            }
            if c.contains("SET") || c.contains("DELETE") || c.contains("CREATE") {
                continue;
            }
            for (how, denied) in [
                (
                    "session",
                    is_denied(&s.query_with(c).params(params()).fetch_all().await),
                ),
                ("cursor", {
                    match s.query_with(c).params(params()).cursor().await {
                        Err(UniError::AuthorizationDenied { .. }) => true,
                        Err(_) => false,
                        Ok(cursor) => is_denied(&cursor.collect_remaining().await),
                    }
                }),
            ] {
                if !denied {
                    ran.push(format!("{user}: {c} ({how})"));
                }
            }
        }
    }
    assert!(
        ran.is_empty(),
        "{} not refused:\n{}",
        ran.len(),
        ran.join("\n")
    );
    Ok(())
}

fn outcome<T: std::fmt::Debug>(r: &uni_db::Result<T>) -> String {
    match r {
        Ok(_) => "ran".to_owned(),
        Err(e) => format!(
            "other error: {}",
            e.to_string().chars().take(120).collect::<String>()
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_within_bounds_still_run() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let mut refused = Vec::new();
    for user in ["barred", "allow_list"] {
        for c in WITHIN {
            let tx = as_user(&db, user).tx().await?;
            if let Err(e) = tx.query(c).await {
                refused.push(format!("{user}: {c}\n    -> {e}"));
            }
            tx.rollback();
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
    Ok(())
}

/// A barred name in another case is another name: a statement that writes it
/// gets no row of the barred one, leaves it as it was, and is not told that it
/// exists. A policy that lists what is allowed refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_in_another_case_reach_nothing_barred() -> Result<()> {
    // `Secret` and `HID` as nobody barred sees them.
    async fn barred_data(db: &Uni) -> Result<Vec<String>> {
        let owner = as_user(db, "owner");
        let mut rows = Vec::new();
        for c in [
            "MATCH (s:Secret) RETURN labels(s) AS l, s.t AS t, s.v AS v ORDER BY t",
            "MATCH (a)-[r:HID]->(b) RETURN r.w AS w, id(a) AS a, id(b) AS b ORDER BY w",
        ] {
            rows.extend(
                owner
                    .query(c)
                    .await?
                    .rows()
                    .iter()
                    .map(|r| format!("{r:?}")),
            );
        }
        Ok(rows)
    }
    for flushed in [true, false] {
        let db = store().await?;
        if !flushed {
            let tx = db.session().tx().await?;
            tx.execute(
                "MATCH (d:Doc {t: 'alpha'}) CREATE (d)-[:HID {w: 2.0}]->(:Secret {t: 'classified too'})",
            )
            .await?;
            tx.commit().await?;
        }
        register(&db)?;
        let before = barred_data(&db).await?;
        let catalog = || {
            let schema = db.schema().current();
            serde_json::json!({
                "labels": &schema.labels,
                "edge_types": &schema.edge_types,
                "indexes": &schema.indexes,
                "constraints": &schema.constraints,
                "properties": [
                    schema.properties.get("Secret"),
                    schema.properties.get("HID"),
                ],
            })
        };
        let declared = catalog();
        for c in OTHER_CASE {
            for user in ["barred", "allow_list"] {
                let tx = as_user(&db, user).tx().await?;
                let r = in_tx(&tx, c).fetch_all().await;
                let said = match &r {
                    Ok(rows) => format!("{:?} {:?}", rows.rows(), rows.warnings()),
                    Err(e) => format!("{e} {e:?}"),
                };
                if user == "allow_list" {
                    assert!(is_denied(&r), "{user}: {c}: {said}");
                    tx.rollback();
                    continue;
                }
                assert!(!is_denied(&r), "{user}: {c}: {said}");
                for shown in ["Secret", "HID", "classified"] {
                    // A value the statement itself writes is no answer.
                    assert!(
                        !said.contains(shown) || c.contains(shown),
                        "{user}: {c}, flushed: {flushed}: {said}"
                    );
                }
                match r {
                    Ok(_) => {
                        tx.commit().await?;
                    }
                    Err(_) => tx.rollback(),
                }
                assert_eq!(barred_data(&db).await?, before, "{c}");
            }
        }
        assert_eq!(catalog(), declared);
        // Whoever may read them is told, and a plan that told one principal
        // tells the next, who shares the session's plan cache, nothing.
        let owner = as_user(&db, "owner");
        let barred = owner.clone().with_principal(Arc::new(Principal {
            id: "barred".to_owned(),
            groups: vec![],
            capabilities: CapabilitySet::default(),
        }));
        for (session, told) in [(&owner, true), (&barred, false), (&owner, true)] {
            let r = session.query("MATCH (s:sECRET) RETURN s.t").await?;
            assert_eq!(r.len(), 0);
            let said = r
                .warnings()
                .iter()
                .any(|w| w.to_string().contains("`Secret`"));
            assert_eq!(said, told, "{:?}", r.warnings());
        }
    }
    Ok(())
}

/// The same for names the schema does not declare.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_undeclared_names_have_no_other_spelling() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let owner = as_user(&db, "owner");
    owner
        .run("CREATE (:Secret {t: 'x'})-[:HID]->(:Doc {t: 'y'})")
        .await?;
    register(&db)?;
    let barred = as_user(&db, "barred");
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let r = barred.query("MATCH (s:Secret) RETURN s.t").await;
        assert!(is_denied(&r), "flushed: {flushed}: {r:?}");
        let r = barred.query("MATCH (s:secret) RETURN s.t").await?;
        assert_eq!(r.len(), 0, "flushed: {flushed}");
        let r = barred.query("MATCH (:Doc)<-[r:HID]-() RETURN r").await;
        assert!(is_denied(&r), "flushed: {flushed}: {r:?}");
        let r = barred
            .query("MATCH (:Doc)<-[r:hid]-(:Doc) RETURN r")
            .await?;
        assert_eq!(r.len(), 0, "flushed: {flushed}");
        assert!(r.warnings().is_empty(), "{:?}", r.warnings());
    }
    Ok(())
}

/// DDL names the label it changes, also through a procedure, a parameter, or
/// the name of an index or constraint on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_ddl_names_its_label() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let before = db.schema().current().schema_version;
    let s = as_user(&db, "barred");
    let mut ran = Vec::new();
    for c in [
        "CALL uni.schema.createLabel('Secret', {})",
        "CALL uni.schema.createLabel($l, {})",
        "CALL uni.schema.createEdgeType('HID', ['Doc'], ['Doc'], {})",
        "CALL uni.schema.createEdgeType('NEW', ['Doc'], ['Secret'], {})",
        "CALL uni.schema.createIndex('Secret', 't', {type: 'BTREE'})",
        "CALL uni.schema.createIndex($l, 't', {type: 'BTREE'})",
        "CALL uni.schema.createConstraint('Secret', 'UNIQUE', ['t'])",
        "CALL uni.schema.dropLabel('Secret')",
        "CALL uni.schema.dropEdgeType('HID')",
        "CALL uni.schema.dropIndex('secret_t')",
        "CALL uni.schema.dropIndex($idx)",
        "CALL uni.schema.dropConstraint('secret_c')",
        "DROP INDEX secret_t",
        "DROP CONSTRAINT secret_c",
        "DROP LABEL Secret",
        "ALTER LABEL Secret ADD PROPERTY x STRING",
    ] {
        let tx = s.tx().await?;
        let r = in_tx(&tx, c).param("idx", "secret_t").fetch_all().await;
        tx.rollback();
        if !is_denied(&r) {
            ran.push(format!("{c} -> {}", outcome(&r)));
        }
    }
    assert!(ran.is_empty(), "{}", ran.join("\n"));
    assert_eq!(db.schema().current().schema_version, before);
    Ok(())
}

/// A named projection carries the labels it was built from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_named_projection_keeps_its_labels() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    for (name, graph_ref) in [
        ("hidden", "{nodeLabels: ['Secret'], edgeTypes: ['HID']}"),
        (
            "hidden_q",
            "{nodeQuery: 'MATCH (s:Secret) RETURN id(s) AS id', edgeQuery: \
             'MATCH (a:Secret)-[:HID]->(b:Secret) RETURN id(a) AS source, id(b) AS target'}",
        ),
        ("open", "{nodeLabels: ['Doc'], edgeTypes: ['LIKES']}"),
    ] {
        owner
            .query(&format!(
                "CALL uni.graph.project('{name}', {graph_ref}, {{}}) YIELD name RETURN name"
            ))
            .await?;
    }
    let barred = as_user(&db, "barred");
    let wcc = |name: &str| {
        format!("CALL uni.algo.wcc({{name: '{name}'}}, {{}}) YIELD nodeId RETURN nodeId")
    };
    assert_eq!(barred.query(&wcc("open")).await?.len(), 2);
    for name in ["hidden", "hidden_q"] {
        let r = barred.query(&wcc(name)).await;
        assert!(is_denied(&r), "{name}: {r:?}");
    }
    // Another principal's projection cannot be dropped through its labels.
    let r = barred
        .query("CALL uni.graph.drop('hidden') YIELD dropped RETURN dropped")
        .await;
    assert!(is_denied(&r), "drop: {r:?}");
    Ok(())
}

/// A declared body with a computed label is judged for whoever calls it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_declared_body_with_a_computed_label() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    for (name, label) in [("near_secret", "Secret"), ("near_doc", "Doc")] {
        owner
            .run(format!(
                "CALL uni.plugin.declareProcedure('t.{name}', \
                 'WITH \"{label}\" AS l CALL uni.vector.query(l, \"v\", [1.0, 0.0], 5) YIELD vid \
                 RETURN vid', 'READ', '[]', '[]')"
            ))
            .await?;
    }
    let call = |name: &str| format!("CALL t.{name}() YIELD row_json RETURN row_json");
    owner.query(&call("near_secret")).await?;
    let barred = as_user(&db, "barred");
    let r = barred.query(&call("near_secret")).await;
    assert!(is_denied(&r), "{r:?}");
    barred.query(&call("near_doc")).await?;
    Ok(())
}

/// A label a declared procedure takes as an argument is judged for its caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_declared_body_with_an_argument_label() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    owner
        .run(
            "CALL uni.plugin.declareProcedure('t.near', \
             'CALL uni.vector.query($l, \"v\", [1.0, 0.0], 5) YIELD vid RETURN vid', \
             'READ', '[]', '[]', '[\"l\"]')",
        )
        .await?;
    let call = |label: &str| format!("CALL t.near('{label}') YIELD row_json RETURN row_json");
    owner.query(&call("Secret")).await?;
    let barred = as_user(&db, "barred");
    let r = barred.query(&call("Secret")).await;
    assert!(is_denied(&r), "{r:?}");
    barred.query(&call("Doc")).await?;
    Ok(())
}

/// A rule body reads what it matches: labels, and every label for a pattern
/// without one, unless a rule binds the variable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_locy_programs() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let s = as_user(&db, "barred");
    for program in [
        "CREATE RULE r AS MATCH (s:Secret) YIELD KEY s",
        "CREATE RULE r AS MATCH (n) YIELD KEY n",
        "CREATE RULE r AS MATCH (d:Doc)-[:HID]->(x:Doc) YIELD KEY d",
        "CREATE RULE r AS MATCH (d:Doc)-[:LIKES]->(x) YIELD KEY d",
        "CALL uni.vector.query('Secret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
        "CALL uni.vector.query('Sec' + 'ret', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
    ] {
        let r = s.locy(program).await;
        assert!(is_denied(&r), "{program}: {r:?}");
    }
    s.locy(
        "CREATE RULE likes AS MATCH (a:Doc)-[:LIKES]->(b:Doc) YIELD KEY a, KEY b\n\
         CREATE RULE both AS MATCH (a:Doc) WHERE a IS likes TO b YIELD KEY a, KEY b",
    )
    .await?;
    Ok(())
}

/// A typed write to a vertex given by id is judged by the labels it has, not
/// by the one the caller says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_typed_writes_look_at_the_vertex() -> Result<()> {
    let db = store().await?;
    let vid = |label: &'static str| {
        let s = db.session();
        async move {
            let r = s
                .query(&format!("MATCH (n:{label}) RETURN id(n) AS id ORDER BY id"))
                .await?;
            anyhow::Ok(uni_common::core::id::Vid::new(
                r.rows()[0].get::<i64>("id")? as u64,
            ))
        }
    };
    let (secret, doc) = (vid("Secret").await?, vid("Doc").await?);
    register(&db)?;
    let tx = as_user(&db, "barred").tx().await?;
    let r = tx
        .update_vertex_properties("Doc", secret, Default::default())
        .await;
    assert!(is_denied(&r), "update: {r:?}");
    let r = tx.delete_vertex_by_vid("Doc", secret).await;
    assert!(is_denied(&r), "delete: {r:?}");
    let r = tx
        .bulk_insert_edges("LIKES", vec![(doc, secret, Default::default())])
        .await;
    assert!(is_denied(&r), "edge: {r:?}");
    tx.bulk_insert_edges("LIKES", vec![(doc, doc, Default::default())])
        .await?;
    tx.update_vertex_properties("Doc", doc, [("t".to_owned(), Value::from("x"))].into())
        .await?;
    tx.rollback();
    Ok(())
}

/// Every load of edges names the labels of the vertices it joins, as
/// `bulk_insert_edges` does: neither edge type below says `Secret` by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_edge_loads_name_their_endpoints() -> Result<()> {
    let db = store().await?;
    db.schema()
        .edge_type("MIX", &["Doc", "Secret"], &["Doc", "Secret"])
        .edge_type("LOOSE", &[], &[])
        .apply()
        .await?;
    // One pair of vertices in storage, one still in memory.
    let s = db.session();
    s.run("CREATE (:Doc {t: 'fresh'}), (:Secret {t: 'fresh'})")
        .await?;
    let vid = |label: &'static str, t: &'static str| {
        let s = db.session();
        async move {
            let q = format!("MATCH (n:{label} {{t: '{t}'}}) RETURN id(n) AS id");
            let id = s.query(&q).await?.rows()[0].get::<i64>("id")?;
            anyhow::Ok(uni_common::core::id::Vid::new(id as u64))
        }
    };
    let pairs = [
        (
            vid("Doc", "alpha").await?,
            vid("Secret", "classified").await?,
        ),
        (vid("Doc", "fresh").await?, vid("Secret", "fresh").await?),
    ];
    register(&db)?;
    let dir = tempfile::tempdir()?;
    let mut ran = Vec::new();
    for user in ["barred", "allow_edges"] {
        for ty in ["MIX", "LOOSE"] {
            for (n, (doc, secret)) in pairs.into_iter().enumerate() {
                for (a, b) in [(doc, secret), (secret, doc)] {
                    let case = format!("{user} {ty} pair {n} {a:?}->{b:?}");
                    let tx = as_user(&db, user).tx().await?;
                    let r = tx
                        .bulk_insert_edges(ty, vec![(a, b, Default::default())])
                        .await;
                    if !is_denied(&r) {
                        ran.push(format!("bulk_insert_edges {case}: {}", outcome(&r)));
                    }
                    let mut bulk = tx.bulk_writer().build()?;
                    let r = bulk
                        .insert_edges(ty, vec![uni_db::EdgeData::new(a, b, Default::default())])
                        .await
                        .map_err(|e| e.downcast::<UniError>().unwrap_or_else(UniError::Internal));
                    if !is_denied(&r) {
                        ran.push(format!("bulk_writer {case}: {}", outcome(&r)));
                    }
                    bulk.abort().await?;
                    let file = dir.path().join("edges.csv");
                    std::fs::write(&file, format!("_src,_dst\n{},{}\n", a.as_u64(), b.as_u64()))?;
                    let copy = format!("COPY {ty} FROM '{}'", crate::paths::slashed(&file));
                    let r = tx.execute(&copy).await;
                    if !is_denied(&r) {
                        ran.push(format!(
                            "COPY FROM in a transaction {case}: {}",
                            outcome(&r)
                        ));
                    }
                    tx.rollback();
                    let r = as_user(&db, user).run(&copy).await;
                    if !is_denied(&r) {
                        ran.push(format!("COPY FROM {case}: {}", outcome(&r)));
                    }
                }
            }
        }
    }
    assert!(
        ran.is_empty(),
        "{} not refused:\n{}",
        ran.len(),
        ran.join("\n")
    );
    let edges = "MATCH ()-[r:MIX|LOOSE]->() RETURN count(r) AS n";
    assert_eq!(s.query(edges).await?.rows()[0].get::<i64>("n")?, 0);

    // Between two visible vertices, every one of them still loads.
    let (a, b) = (pairs[0].0, pairs[1].0);
    let barred = as_user(&db, "barred");
    let tx = barred.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let own = bulk
        .insert_vertices("Doc", vec![[("t".to_owned(), Value::from("own"))].into()])
        .await?[0];
    bulk.insert_edges(
        "MIX",
        vec![
            uni_db::EdgeData::new(a, b, Default::default()),
            uni_db::EdgeData::new(own, a, Default::default()),
        ],
    )
    .await?;
    bulk.commit().await?;
    tx.rollback();
    let file = dir.path().join("edges.csv");
    std::fs::write(&file, format!("_src,_dst\n{},{}\n", a.as_u64(), b.as_u64()))?;
    barred
        .run(&format!(
            "COPY LOOSE FROM '{}'",
            crate::paths::slashed(&file)
        ))
        .await?;
    assert_eq!(s.query(edges).await?.rows()[0].get::<i64>("n")?, 3);
    Ok(())
}

/// A commit stream tells a principal only of commits it may read about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_watch_is_judged() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    let mut barred = as_user(&db, "barred").watch();
    let mut allow_list = as_user(&db, "allow_list").watch_with().build();
    let mut everything = owner.watch();
    owner.run("CREATE (:Secret {t: 's2'})").await?;
    owner.run("CREATE (:Doc {t: 'd2'})").await?;
    owner
        .run("CREATE (:Doc {t: 'd3'}), (:Secret {t: 's3'})")
        .await?;
    owner.run("CREATE (:Doc {t: 'd4'})").await?;

    let wait = Duration::from_secs(5);
    let mut all = Vec::new();
    for _ in 0..4 {
        let n = tokio::time::timeout(wait, everything.next())
            .await?
            .context("open")?;
        all.push(n.labels_affected);
    }
    assert_eq!(all[0], ["Secret"]);
    for (who, stream) in [("barred", &mut barred), ("allow_list", &mut allow_list)] {
        // The commit of a `Secret` alone is not shown; the one of both shows
        // the `Doc`, says that something is hidden, and does not count it.
        for redacted in [false, true, false] {
            let n = tokio::time::timeout(wait, stream.next())
                .await
                .with_context(|| format!("{who}: no commit delivered"))?
                .context("open")?;
            assert_eq!(n.labels_affected, ["Doc"], "{who}: {n:?}");
            assert_eq!(n.redacted, redacted, "{who}: {n:?}");
            assert_eq!(n.mutation_count, usize::from(!redacted), "{who}: {n:?}");
            assert!(n.mutations.is_none(), "{who} received rows");
        }
        let more = tokio::time::timeout(Duration::from_millis(200), stream.next()).await;
        assert!(more.is_err(), "{who}: {more:?}");
    }
    Ok(())
}

/// Declaring a trigger subscribes to rows: it needs to read what its filter
/// names, and every label when it names none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_declared_trigger_filter_is_judged() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let s = as_user(&db, "barred");
    let declare = |name: &str, filter: &str| {
        format!(
            "CALL uni.plugin.declareTrigger('t.{name}', '{filter}', 'CREATE (:Doc {{t: \"x\"}})') \
             YIELD registered RETURN registered"
        )
    };
    for (i, filter) in ["CREATE ON :Secret", "CREATE ON -[:HID]-", "CREATE", ""]
        .iter()
        .enumerate()
    {
        let r = s.run(declare(&format!("f{i}"), filter)).await;
        assert!(is_denied(&r), "{filter:?}: {r:?}");
    }
    s.run(declare("ok", "DELETE ON :Doc")).await?;
    Ok(())
}

/// A dropped declaration stops running: procedures are not callable, triggers
/// do not fire, siblings stay, and the name can be declared again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_drop_declared_unregisters() -> Result<()> {
    let db = store().await?;
    let s = as_user(&db, "owner");
    let count = |label: &'static str| {
        let s = s.clone();
        async move {
            anyhow::Ok(
                s.query(&format!("MATCH (n:{label}) RETURN count(n) AS n"))
                    .await?
                    .rows()[0]
                    .get::<i64>("n")?,
            )
        }
    };
    let procedure = |name: &str, v: i64| {
        format!(
            "CALL uni.plugin.declareProcedure('t.{name}', 'RETURN {v} AS v', 'READ', '[]', '[]')"
        )
    };
    let trigger = |name: &str, label: &str| {
        format!(
            "CALL uni.plugin.declareTrigger('t.{name}', 'CREATE ON :Doc', 'CREATE (:{label})') \
             YIELD registered RETURN registered"
        )
    };
    s.run(procedure("gone", 1)).await?;
    s.run(procedure("stays", 2)).await?;
    s.run(trigger("trig_gone", "FiredGone")).await?;
    s.run(trigger("trig_stays", "FiredStays")).await?;
    for name in ["gone", "trig_gone"] {
        let r = s
            .run(format!(
                "CALL uni.plugin.dropDeclared('t.{name}') YIELD removed RETURN removed"
            ))
            .await?;
        assert!(r.rows()[0].get::<bool>("removed")?);
    }
    let call = |name: &str| format!("CALL t.{name}() YIELD row_json RETURN row_json");
    assert!(
        s.query(&call("gone")).await.is_err(),
        "a dropped procedure ran"
    );
    s.query(&call("stays")).await?;
    s.run("CREATE (:Doc {t: 'fires'})").await?;
    for _ in 0..50 {
        if count("FiredStays").await? > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(count("FiredStays").await?, 1, "the sibling trigger");
    assert_eq!(count("FiredGone").await?, 0, "a dropped trigger fired");
    // Declared again, it runs its new body.
    s.run(procedure("gone", 3)).await?;
    let r = s.query(&call("gone")).await?;
    assert!(r.rows()[0].get::<String>("row_json")?.contains('3'));
    Ok(())
}

/// A session-level program refuses DDL commands, as it refuses the procedures
/// that do the same: neither can be deferred to `tx.apply`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_labels_session_locy_refuses_ddl() -> Result<()> {
    let db = store().await?;
    let dir = tempfile::tempdir()?;
    let before = db.schema().current().schema_version;
    let s = db.session();
    let mut ran = Vec::new();
    let copy = format!(
        "COPY Doc TO '{}/out.csv'",
        crate::paths::slashed(dir.path())
    );
    for c in [
        "CREATE LABEL ViaLocy (x INT)",
        "CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)",
        "ALTER LABEL Doc ADD PROPERTY y STRING",
        "DROP INDEX secret_t",
        "VACUUM",
        "CHECKPOINT",
        copy.as_str(),
        "CALL uni.schema.createLabel('ViaLocy', {})",
    ] {
        if s.locy(c).await.is_ok() {
            ran.push(c);
        }
        if s.prepare_locy(c).await?.execute(&[]).await.is_ok() {
            ran.push(c);
        }
    }
    assert!(ran.is_empty(), "a session-level program ran {ran:#?}");
    assert_eq!(db.schema().current().schema_version, before);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    // Reads, and DDL in a transaction, are unchanged.
    s.locy("MATCH (d:Doc) RETURN d.t").await?;
    let tx = s.tx().await?;
    tx.locy("CREATE LABEL ViaTxLocy (x INT)").await?;
    tx.commit().await?;
    assert!(db.label_exists("ViaTxLocy").await?);
    Ok(())
}

/// A label stays where a relationship's declaration requires it. Whoever may
/// not read the relationship is not told its type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_label_kept_for_a_barred_relationship_does_not_name_it() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    let run = async |s: &Session, cypher: &str| -> Result<String> {
        let tx = s.tx().await?;
        let error = tx.execute(cypher).await.map(drop).unwrap_err();
        Ok(error.to_string())
    };
    // `beta` is the target of `LIKES` too, which `barred` may read.
    let both = "MATCH (d:Doc {t: 'beta'}) REMOVE d:Doc";
    owner
        .run("MATCH (a:Doc {t: 'alpha'}), (b:Doc {t: 'beta'}) CREATE (a)-[:HID]->(b)")
        .await?;
    for _ in 0..20 {
        let error = run(&as_user(&db, "barred"), both).await?;
        assert!(error.contains("LIKES") && !error.contains("HID"), "{error}");
    }
    let only = "MATCH (d:Doc {t: 'gamma'}) REMOVE d:Doc";
    owner
        .run("CREATE (:Doc {t: 'gamma'})-[:HID]->(:Secret {t: 'x'})")
        .await?;
    let error = run(&as_user(&db, "barred"), only).await?;
    assert!(error.contains("relationship"), "{error}");
    assert!(
        !error.contains("HID") && !error.contains("Secret"),
        "{error}"
    );
    let error = run(&owner, only).await?;
    assert!(error.contains("'HID'"), "{error}");
    Ok(())
}

/// `KEEPS` may be read; that it takes a `Secret` may not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_refused_endpoint_does_not_name_a_barred_label() -> Result<()> {
    let db = store().await?;
    db.schema()
        .label("Plain")
        .property_nullable("t", DataType::String)
        .done()
        .edge_type("KEEPS", &["Doc"], &["Doc", "Secret"])
        .done()
        .edge_type("HOLDS", &["Doc"], &["Secret"])
        .done()
        .apply()
        .await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    owner
        .run(
            "CREATE (:Plain {t: 'p'}), (:Plain:Secret {t: 'both'}), \
             (:Doc {t: 'from'})-[:KEEPS]->(:Doc {t: 'to'})",
        )
        .await?;
    let ids = owner
        .query("MATCH (d:Doc {t: 'alpha'}), (p:Plain {t: 'p'}) RETURN id(d) AS d, id(p) AS p")
        .await?;
    let id = |name: &str| -> Result<uni_common::core::id::Vid> {
        let id = ids.rows()[0].get::<i64>(name)?;
        Ok(uni_common::core::id::Vid::new(u64::try_from(id)?))
    };
    let (doc, plain) = (id("d")?, id("p")?);

    let statements = [
        ("CREATE (:Doc)-[:KEEPS]->(:Plain)", vec!["Doc", "Secret"]),
        ("CREATE (:Doc)-[:HOLDS]->(:Plain)", vec!["Secret"]),
        (
            "MATCH (d:Doc {t: 'to'}) REMOVE d:Doc",
            vec!["Doc", "Secret"],
        ),
    ];
    for (user, sees) in [("barred", false), ("owner", true)] {
        let session = as_user(&db, user);
        let mut errors = Vec::new();
        for (statement, declared) in &statements {
            let tx = session.tx().await?;
            let error = tx.execute(*statement).await.map(drop).unwrap_err();
            errors.push((statement.to_string(), error, declared.clone()));
        }
        for (ty, declared) in [("KEEPS", vec!["Doc", "Secret"]), ("HOLDS", vec!["Secret"])] {
            let edge = vec![(doc, plain, Default::default())];
            let tx = session.tx().await?;
            let error = tx.bulk_insert_edges(ty, edge).await.unwrap_err();
            errors.push((format!("bulk_insert_edges {ty}"), error, declared.clone()));
            // A session has one transaction at a time, and `let` ends none.
            drop(tx);
            let tx = session.tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let edge = uni_db::EdgeData::new(doc, plain, Default::default());
            let error = bulk.insert_edges(ty, vec![edge]).await.unwrap_err();
            let error = error
                .downcast::<UniError>()
                .unwrap_or_else(UniError::Internal);
            errors.push((format!("bulk_writer {ty}"), error, declared));
            bulk.abort().await?;
        }
        for (at, error, declared) in errors {
            let at = format!("{user}: {at}: {error}");
            assert_eq!(error.to_string().contains("Secret"), sees, "{at}");
            let UniError::EdgeEndpointViolation { allowed, .. } = error else {
                panic!("{at}");
            };
            let expected: Vec<&str> = declared
                .into_iter()
                .filter(|label| sees || *label != "Secret")
                .collect();
            assert_eq!(allowed, expected, "{at}");
        }
    }
    Ok(())
}

/// The name is taken by an index the principal may not know of.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_taken_index_name_does_not_name_a_barred_label() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let owner = as_user(&db, "owner");
    let barred = as_user(&db, "barred");
    // There is one of this name on `Secret`, of the same kind or another.
    for taken in [
        "CREATE INDEX secret_t FOR (d:Doc) ON (d.t)",
        "CREATE INDEX secret_fts FOR (d:Doc) ON (d.t)",
        "CREATE FULLTEXT INDEX secret_t FOR (d:Doc) ON EACH [d.t]",
        "CREATE FULLTEXT INDEX secret_fts FOR (d:Doc) ON EACH [d.t]",
    ] {
        let error = barred.run(taken).await.map(drop).unwrap_err().to_string();
        assert!(error.contains("already exists"), "{taken}: {error}");
        assert!(!error.contains("Secret"), "{taken}: {error}");
        let error = owner.run(taken).await.map(drop).unwrap_err().to_string();
        assert!(error.contains("Secret"), "{taken}: {error}");
    }
    Ok(())
}

/// Checks the refusal of a write by a constraint of the kind `rule` on `Secret`:
/// to whom it `shows` the label, the constraint and its property.
fn check_refusal<T>(result: uni_db::Result<T>, rule: &str, shows: bool, at: &str) {
    let Err(error) = result else {
        panic!("{at}: accepted");
    };
    let text = error.to_string();
    let at = format!("{at}: {text}");
    assert!(matches!(error, UniError::Constraint { .. }), "{at}");
    assert!(text.contains(rule), "{at}");
    assert_eq!(text.contains("Secret"), shows, "{at}");
    if !shows {
        // The names of its constraints and of its properties.
        assert!(!text.contains("secret_"), "{at}");
        assert!(!text.contains("sp_"), "{at}");
    }
}

/// A vertex that is `Plain` and `Secret` is written by who may read `Plain`,
/// and held to the constraints of `Secret`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_a_broken_constraint_does_not_name_a_barred_label() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let mut secret = db
        .schema()
        .label("Plain")
        .property_nullable("t", DataType::String)
        .done()
        .label("Secret")
        .property("sp_n", DataType::Int64);
    for property in ["sp_u", "sp_k", "sp_e", "sp_c", "sp_late"] {
        secret = secret.property_nullable(property, DataType::Int64);
    }
    secret.apply().await?;
    let session = db.session();
    session
        .run(
            "UNWIND [1, 2] AS i \
             CREATE (:Plain:Secret {t: toString(i), sp_n: i, sp_u: i, sp_k: i, sp_e: i, sp_c: i})",
        )
        .await?;
    for ddl in [
        "CREATE CONSTRAINT secret_u ON (s:Secret) ASSERT s.sp_u IS UNIQUE",
        "CREATE CONSTRAINT secret_k ON (s:Secret) ASSERT s.sp_k IS NODE KEY",
        "CREATE CONSTRAINT secret_e ON (s:Secret) ASSERT EXISTS(s.sp_e)",
        "CREATE CONSTRAINT secret_c ON (s:Secret) ASSERT s.sp_c >= 0",
    ] {
        session.run(ddl).await?;
    }
    let incomplete = || vec![HashMap::from([("sp_u".to_owned(), Value::Int(9))])];
    // Every name is shown where no policy is registered.
    let refused = session.run("CREATE (:Secret {sp_u: 9})").await;
    check_refusal(refused, "NOT NULL", true, "no policy");
    let tx = session.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let error = bulk.insert_vertices("Secret", incomplete()).await;
    assert!(error.unwrap_err().to_string().contains("Secret"));
    bulk.abort().await?;
    drop(tx);

    register(&db)?;
    let owner = as_user(&db, "owner");
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (user, shows) in [("barred", false), ("owner", true)] {
            let session = as_user(&db, user);
            for (rule, change) in [
                ("NOT NULL", "SET p.sp_n = null"),
                ("NOT NULL", "REMOVE p.sp_n"),
                ("UNIQUE", "SET p.sp_u = 1"),
                ("NODE KEY", "SET p.sp_k = 1"),
                ("NODE KEY", "REMOVE p.sp_k"),
                ("EXISTS", "REMOVE p.sp_e"),
                ("CHECK", "SET p.sp_c = -1"),
            ] {
                let refused = session
                    .run(&format!("MATCH (p:Plain {{t: '2'}}) {change}"))
                    .await;
                let at = format!("{user}: flushed={flushed}: {change}");
                check_refusal(refused, rule, shows, &at);
            }
            // Declared while the transaction is open, so its commit is refused.
            let tx = session.tx().await?;
            tx.execute("MATCH (p:Plain {t: '2'}) SET p.sp_late = -1")
                .await?;
            owner
                .run("CREATE CONSTRAINT secret_late ON (s:Secret) ASSERT s.sp_late >= 0")
                .await?;
            let at = format!("{user}: flushed={flushed}: commit");
            check_refusal(tx.commit().await, "CHECK", shows, &at);
            owner.run("DROP CONSTRAINT secret_late").await?;
        }
    }

    // A load of the label by who may write it.
    let tx = owner.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let error = bulk.insert_vertices("Secret", incomplete()).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("Secret"), "{error}");
    bulk.abort().await?;
    Ok(())
}
