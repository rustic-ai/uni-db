// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The property list of a trigger subscription.
//!
//! `TriggerSubscription::properties` was accepted and ignored: a trigger on
//! `x` also fired when `y` changed. An update is now delivered only when a
//! listed property has another value than before the transaction, whether the
//! vertex or edge is still in memory or was flushed, once or several times.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, LargeBinaryArray};
use parking_lot::Mutex;
use uni_common::core::schema::CrdtType;
use uni_db::{DataType, Uni, Value};
use uni_plugin::traits::trigger::{
    FireMode, MutationBatch, TriggerContext, TriggerEventMask, TriggerOutcome, TriggerPhase,
    TriggerPlugin, TriggerSubscription,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginError, PluginId, PluginRegistrar};

use super::event_support::{event_ids, event_kinds, register_trigger};

const NODE_CREATE: u8 = 1;
const NODE_UPDATE: u8 = 2;
const NODE_DELETE: u8 = 3;
const EDGE_CREATE: u8 = 4;
const EDGE_UPDATE: u8 = 5;

/// One row: its kind, its entity and its decoded pre-image.
type Row = (u8, i64, Option<Value>);
/// The rows of each `fire` call.
type Fires = Arc<Mutex<Vec<Vec<Row>>>>;

struct Recorder {
    sub: TriggerSubscription,
    fires: Fires,
}

impl TriggerPlugin for Recorder {
    fn subscription(&self) -> &TriggerSubscription {
        &self.sub
    }

    fn fire(
        &self,
        _: TriggerContext<'_>,
        batch: &MutationBatch,
    ) -> Result<TriggerOutcome, FnError> {
        let events = &batch.events;
        let olds = events
            .column_by_name("old_value")
            .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>())
            .expect("old_value is LargeBinary");
        let rows = event_kinds(events)
            .into_iter()
            .zip(event_ids(events))
            .enumerate()
            .map(|(i, (kind, id))| {
                let old = olds.is_valid(i).then(|| {
                    uni_common::cypher_value_codec::decode(olds.value(i)).expect("encoded map")
                });
                (kind, id, old)
            })
            .collect();
        self.fires.lock().push(rows);
        Ok(TriggerOutcome::Continue)
    }
}

fn subscription(properties: &[&str], phase: TriggerPhase, mode: FireMode) -> TriggerSubscription {
    TriggerSubscription {
        phase,
        events: TriggerEventMask::NODE_CREATE
            .union(TriggerEventMask::NODE_UPDATE)
            .union(TriggerEventMask::NODE_DELETE)
            .union(TriggerEventMask::EDGE_CREATE)
            .union(TriggerEventMask::EDGE_UPDATE),
        labels: Some(vec!["V".into()]),
        edge_types: Some(vec!["R".into()]),
        properties: Some(properties.iter().map(|p| (*p).into()).collect()),
        predicate_source: None,
        fire_mode: mode,
        docs: format!("on {properties:?}"),
    }
}

fn record(db: &Uni, id: &str, properties: &[&str], phase: TriggerPhase) -> Result<Fires> {
    let fires = Fires::default();
    let sub = subscription(properties, phase, FireMode::Synchronous);
    register_trigger(
        db,
        id,
        Arc::new(Recorder {
            sub,
            fires: Arc::clone(&fires),
        }),
    )?;
    Ok(fires)
}

async fn declared_db() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("V")
        .property_nullable("x", DataType::Int64)
        .property_nullable("y", DataType::Int64)
        .property_nullable("day", DataType::Date)
        .property_nullable("tags", DataType::Crdt(CrdtType::GSet))
        .done()
        .edge_type("R", &["V"], &["V"])
        .property_nullable("w", DataType::Int64)
        .property_nullable("z", DataType::Int64)
        .done()
        .apply()
        .await?;
    Ok(db)
}

async fn run(db: &Uni, cypher: &str) -> Result<()> {
    run_all(db, &[cypher]).await
}

/// Runs `statements` in one transaction.
async fn run_all(db: &Uni, statements: &[&str]) -> Result<()> {
    let tx = db.session().tx().await?;
    for cypher in statements {
        tx.execute(cypher).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// The kinds of all rows fired on so far, which it clears.
fn take_kinds(fires: &Fires) -> Vec<u8> {
    std::mem::take(&mut *fires.lock())
        .into_iter()
        .flatten()
        .map(|(kind, ..)| kind)
        .collect()
}

/// The statements every arm runs, and whether each changes `x`.
const VERTEX_UPDATES: &[(&str, bool)] = &[
    ("MATCH (v:V) SET v.y = 7", false),
    ("MATCH (v:V) SET v.x = 1", false),
    ("MATCH (v:V) SET v += {y: 8, extra: 'e'}", false),
    ("MATCH (v:V) SET v.missing = null", false),
    ("MATCH (v:V) SET v.x = 2", true),
    ("MATCH (v:V) SET v.y = 9, v.x = 3", true),
    ("MATCH (v:V) REMOVE v.y", false),
    ("MATCH (v:V) REMOVE v.x", true),
    ("MATCH (v:V) REMOVE v.x", false),
    ("MATCH (v:V) SET v.x = 1", true),
    ("MATCH (v:V) SET v = {y: 1}", true),
];

async fn vertex_updates(db: Uni, flush: bool) -> Result<()> {
    run(
        &db,
        "CREATE (:V {x: 1, y: 1, day: date('2024-01-02'), extra: 'd'})",
    )
    .await?;
    let on_x = record(&db, "on-x", &["x"], TriggerPhase::BeforeCommit)?;
    let on_date = record(
        &db,
        "on-date",
        &["day", "absent"],
        TriggerPhase::AfterCommit,
    )?;
    for (step, (cypher, changes)) in VERTEX_UPDATES.iter().enumerate() {
        if flush {
            db.flush().await?;
        }
        run(&db, cypher).await?;
        let expected: &[u8] = if *changes { &[NODE_UPDATE] } else { &[] };
        assert_eq!(take_kinds(&on_x), expected, "step {step}: {cypher}");
        // Only the last statement, which replaces the map, drops the date.
        let expected: &[u8] = if step + 1 == VERTEX_UPDATES.len() {
            &[NODE_UPDATE]
        } else {
            &[]
        };
        assert_eq!(take_kinds(&on_date), expected, "step {step}: {cypher}");
    }
    Ok(())
}

#[tokio::test]
async fn an_update_fires_only_when_a_listed_property_changes() -> Result<()> {
    vertex_updates(declared_db().await?, false).await
}

/// Each version is flushed on its own, so storage holds many rows of the
/// vertex; the pre-image is the newest of them.
#[tokio::test]
async fn a_flushed_vertex_is_compared_with_its_newest_version() -> Result<()> {
    vertex_updates(declared_db().await?, true).await
}

/// The rows of an undeclared label live in the main table only.
#[tokio::test]
async fn a_flushed_vertex_of_an_undeclared_label_is_an_update() -> Result<()> {
    vertex_updates(Uni::in_memory().build().await?, true).await
}

#[tokio::test]
async fn the_pre_image_is_the_newest_flushed_version() -> Result<()> {
    let db = declared_db().await?;
    let on_x = record(&db, "on-x", &["x"], TriggerPhase::AfterCommit)?;
    run(&db, "CREATE (:V {x: 0})").await?;
    for x in 1..5_i64 {
        db.flush().await?;
        on_x.lock().clear();
        run(&db, &format!("MATCH (v:V) SET v.x = {x}")).await?;
        let fires = on_x.lock().clone();
        assert_eq!(fires.len(), 1);
        assert_eq!(fires[0].len(), 1);
        assert_eq!(
            fires[0][0].2,
            Some(Value::Map(HashMap::from([(
                "x".to_owned(),
                Value::Int(x - 1)
            )])))
        );
    }
    Ok(())
}

#[tokio::test]
async fn edges_are_filtered_the_same_way() -> Result<()> {
    for flush in [false, true] {
        let db = declared_db().await?;
        run(&db, "CREATE (:V)-[:R {w: 1, z: 1}]->(:V)").await?;
        let on_w = record(&db, "on-w", &["w"], TriggerPhase::AfterCommit)?;
        for (cypher, changes) in [
            ("MATCH ()-[r:R]->() SET r.z = 2", false),
            ("MATCH ()-[r:R]->() SET r.w = 1", false),
            ("MATCH ()-[r:R]->() SET r.w = 2", true),
            ("MATCH ()-[r:R]->() REMOVE r.z", false),
            ("MATCH ()-[r:R]->() REMOVE r.w", true),
        ] {
            if flush {
                db.flush().await?;
            }
            run(&db, cypher).await?;
            let expected: &[u8] = if changes { &[EDGE_UPDATE] } else { &[] };
            assert_eq!(take_kinds(&on_w), expected, "flush {flush}: {cypher}");
        }
    }
    Ok(())
}

/// The list is about updates; the transaction is one update of what it changes.
#[tokio::test]
async fn creates_and_deletes_pass_and_a_transaction_counts_as_one_change() -> Result<()> {
    let db = declared_db().await?;
    let on_x = record(&db, "on-x", &["x"], TriggerPhase::AfterCommit)?;
    run(&db, "CREATE (:V {y: 1})-[:R {z: 1}]->(:V {y: 2})").await?;
    assert_eq!(take_kinds(&on_x), [NODE_CREATE, NODE_CREATE, EDGE_CREATE]);
    run_all(
        &db,
        &[
            "MATCH (v:V {y: 1}) SET v.x = 5",
            "MATCH (v:V {y: 1}) REMOVE v.x",
        ],
    )
    .await?;
    assert_eq!(take_kinds(&on_x), [0u8; 0], "there and back is no change");
    run(&db, "MATCH (v:V) DETACH DELETE v").await?;
    assert_eq!(take_kinds(&on_x), [NODE_DELETE, NODE_DELETE]);
    Ok(())
}

/// A commit reaches the trigger as one batch of the selected rows, by id.
#[tokio::test]
async fn a_batch_holds_the_selected_rows_in_id_order() -> Result<()> {
    let db = declared_db().await?;
    run(&db, "UNWIND range(1, 50) AS i CREATE (:V {x: i, y: i})").await?;
    let on_x = record(&db, "on-x", &["x"], TriggerPhase::AfterCommit)?;
    run(
        &db,
        "MATCH (v:V) SET v.y = 0, v.x = CASE WHEN v.x % 2 = 0 THEN -v.x ELSE v.x END",
    )
    .await?;
    let fires = on_x.lock().clone();
    assert_eq!(fires.len(), 1, "one batch per commit");
    let ids: Vec<i64> = fires[0].iter().map(|(_, id, _)| *id).collect();
    assert_eq!(ids.len(), 25);
    assert!(ids.is_sorted(), "{ids:?}");
    for (_, _, old) in &fires[0] {
        let Some(Value::Map(old)) = old else {
            panic!("an update has a pre-image");
        };
        assert!(matches!(old["x"], Value::Int(x) if x > 0 && x % 2 == 0));
        assert_eq!(old["x"], old["y"]);
    }
    Ok(())
}

/// A write of another property stores the CRDT again; its state is the same.
#[tokio::test]
async fn an_untouched_crdt_is_not_a_change() -> Result<()> {
    let db = declared_db().await?;
    run(
        &db,
        r#"CREATE (:V {x: 1, tags: '{"t": "gs", "d": {"elements": ["a", "b", "c", "d"]}}'})"#,
    )
    .await?;
    let on_tags = record(&db, "on-tags", &["tags"], TriggerPhase::AfterCommit)?;
    for flush in [false, true] {
        if flush {
            db.flush().await?;
        }
        run(&db, "MATCH (v:V) SET v.x = v.x + 1").await?;
        assert_eq!(take_kinds(&on_tags), [0u8; 0], "flush {flush}");
        let element = if flush { "f" } else { "e" };
        run(
            &db,
            &format!(
                r#"MATCH (v:V) SET v.tags = '{{"t": "gs", "d": {{"elements": ["{element}"]}}}}'"#
            ),
        )
        .await?;
        assert_eq!(take_kinds(&on_tags), [NODE_UPDATE], "flush {flush}");
    }
    Ok(())
}

/// No event has the kind `PROPERTY_CHANGE`, so a trigger on it alone never
/// fired. It is refused instead.
#[tokio::test]
async fn a_subscription_to_property_change_alone_is_refused() -> Result<()> {
    let db = declared_db().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Trigger]);
    let register = |events| {
        let mut sub = subscription(&["x"], TriggerPhase::AfterCommit, FireMode::Synchronous);
        sub.events = events;
        let mut r = PluginRegistrar::new(PluginId::new("pc"), &caps, db.plugin_registry());
        r.trigger(Arc::new(Recorder {
            sub,
            fires: Fires::default(),
        }))
        .map(|_| ())
    };
    let err = register(TriggerEventMask::PROPERTY_CHANGE).expect_err("it would never fire");
    assert!(
        matches!(err, PluginError::SurfaceUnsupported { .. }),
        "{err}"
    );
    assert!(err.to_string().contains("NODE_UPDATE"), "{err}");
    register(TriggerEventMask::PROPERTY_CHANGE.union(TriggerEventMask::NODE_UPDATE))?;
    Ok(())
}
