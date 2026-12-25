// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What an event row says about the entity: `old_value`, `new_value` and
//! `changed_properties`.
//!
//! `new_value` was always null and a `property` column always empty.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, LargeBinaryArray, ListArray, RecordBatch, StringArray};
use parking_lot::Mutex;
use uni_common::core::schema::CrdtType;
use uni_db::{DataType, Uni, UniConfig, Value};
use uni_plugin::FnError;
use uni_plugin::traits::trigger::{
    FireMode, MutationBatch, TriggerContext, TriggerEventMask, TriggerOutcome, TriggerPhase,
    TriggerPlugin, TriggerSubscription,
};

use super::event_support::{attach_cdc, event_kinds, register_trigger, wait_for_batches};

const NODE_CREATE: u8 = 1;
const NODE_UPDATE: u8 = 2;
const NODE_DELETE: u8 = 3;
const EDGE_CREATE: u8 = 4;
const EDGE_UPDATE: u8 = 5;
const EDGE_DELETE: u8 = 6;
const LABEL_ADDED: u8 = 8;

type Props = HashMap<String, Value>;

/// One event row.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    kind: u8,
    label: String,
    changed: Option<Vec<String>>,
    old: Option<Props>,
    new: Option<Props>,
}

fn rows_of(batch: &RecordBatch) -> Vec<Row> {
    let labels = batch
        .column_by_name("label")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .expect("label is Utf8");
    let changed = batch
        .column_by_name("changed_properties")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>())
        .expect("changed_properties is a list");
    let state = |column: &str, row: usize| -> Option<Props> {
        let cells = batch
            .column_by_name(column)
            .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>())
            .expect("a state is LargeBinary");
        cells.is_valid(row).then(|| {
            match uni_common::cypher_value_codec::decode(cells.value(row)) {
                Ok(Value::Map(map)) => map,
                other => panic!("{column} is not an encoded map: {other:?}"),
            }
        })
    };
    event_kinds(batch)
        .into_iter()
        .enumerate()
        .map(|(row, kind)| Row {
            kind,
            label: labels.value(row).to_owned(),
            changed: changed.is_valid(row).then(|| {
                let names = changed.value(row);
                let names = names
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("of strings");
                names.iter().flatten().map(str::to_owned).collect()
            }),
            old: state("old_value", row),
            new: state("new_value", row),
        })
        .collect()
}

struct Recorder {
    sub: TriggerSubscription,
    rows: Arc<Mutex<Vec<Row>>>,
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
        self.rows.lock().extend(rows_of(&batch.events));
        Ok(TriggerOutcome::Continue)
    }
}

/// Records every row of `db`'s commits and loads from now on.
fn record(db: &Uni) -> Result<Arc<Mutex<Vec<Row>>>> {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let events = [
        TriggerEventMask::NODE_CREATE,
        TriggerEventMask::NODE_UPDATE,
        TriggerEventMask::NODE_DELETE,
        TriggerEventMask::EDGE_CREATE,
        TriggerEventMask::EDGE_UPDATE,
        TriggerEventMask::EDGE_DELETE,
    ]
    .into_iter()
    .fold(TriggerEventMask::LABEL_ADDED, TriggerEventMask::union);
    let sub = TriggerSubscription {
        phase: TriggerPhase::AfterCommit,
        events,
        labels: None,
        edge_types: None,
        properties: None,
        predicate_source: None,
        fire_mode: FireMode::Synchronous,
        docs: "records states".to_owned(),
    };
    register_trigger(
        db,
        "states",
        Arc::new(Recorder {
            sub,
            rows: Arc::clone(&rows),
        }),
    )?;
    Ok(rows)
}

async fn declared_db() -> Result<Uni> {
    declare(Uni::in_memory().build().await?).await
}

async fn declare(db: Uni) -> Result<Uni> {
    db.schema()
        .label("V")
        .property_nullable("x", DataType::Int64)
        .property_nullable("y", DataType::Int64)
        .property_nullable("tags", DataType::Crdt(CrdtType::GSet))
        .done()
        .label("W")
        .property_nullable("x", DataType::Int64)
        .done()
        .edge_type("R", &["V"], &["V"])
        .property_nullable("w", DataType::Int64)
        .done()
        .apply()
        .await?;
    Ok(db)
}

async fn run(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

fn props(entries: &[(&str, i64)]) -> Option<Props> {
    Some(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Value::Int(*v)))
            .collect(),
    )
}

fn row(kind: u8, label: &str, changed: &[&str], old: Option<Props>, new: Option<Props>) -> Row {
    Row {
        kind,
        label: label.to_owned(),
        changed: Some(changed.iter().map(|c| (*c).to_owned()).collect()),
        old,
        new,
    }
}

#[tokio::test]
async fn a_vertex_event_carries_both_states() -> Result<()> {
    for flush in [false, true] {
        let db = declared_db().await?;
        let rows = record(&db)?;
        let steps = [
            (
                "CREATE (:V {x: 1, y: 2, extra: 3})",
                row(
                    NODE_CREATE,
                    "V",
                    &["extra", "x", "y"],
                    None,
                    props(&[("x", 1), ("y", 2), ("extra", 3)]),
                ),
            ),
            (
                "MATCH (v:V) SET v.y = 5, v.x = 1",
                row(
                    NODE_UPDATE,
                    "V",
                    &["y"],
                    props(&[("x", 1), ("y", 2), ("extra", 3)]),
                    props(&[("x", 1), ("y", 5), ("extra", 3)]),
                ),
            ),
            (
                "MATCH (v:V) REMOVE v.extra, v.x",
                row(
                    NODE_UPDATE,
                    "V",
                    &["extra", "x"],
                    props(&[("x", 1), ("y", 5), ("extra", 3)]),
                    props(&[("y", 5)]),
                ),
            ),
            (
                "MATCH (v:V) SET v.y = 5",
                row(
                    NODE_UPDATE,
                    "V",
                    &[],
                    props(&[("y", 5)]),
                    props(&[("y", 5)]),
                ),
            ),
            (
                "MATCH (v:V) DELETE v",
                row(NODE_DELETE, "V", &["y"], props(&[("y", 5)]), None),
            ),
        ];
        for (cypher, expected) in steps {
            if flush {
                db.flush().await?;
            }
            run(&db, cypher).await?;
            assert_eq!(
                std::mem::take(&mut *rows.lock()),
                [expected],
                "flush {flush}: {cypher}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_edge_event_carries_both_states() -> Result<()> {
    for flush in [false, true] {
        let db = declared_db().await?;
        run(&db, "CREATE (:V {x: 1}), (:V {x: 2})").await?;
        let rows = record(&db)?;
        let steps = [
            (
                "MATCH (a:V {x: 1}), (b:V {x: 2}) CREATE (a)-[:R {w: 1, extra: 2}]->(b)",
                row(
                    EDGE_CREATE,
                    "R",
                    &["extra", "w"],
                    None,
                    props(&[("w", 1), ("extra", 2)]),
                ),
            ),
            (
                "MATCH ()-[r:R]->() SET r.w = 3",
                row(
                    EDGE_UPDATE,
                    "R",
                    &["w"],
                    props(&[("w", 1), ("extra", 2)]),
                    props(&[("w", 3), ("extra", 2)]),
                ),
            ),
            (
                "MATCH ()-[r:R]->() DELETE r",
                row(
                    EDGE_DELETE,
                    "R",
                    &["extra", "w"],
                    props(&[("w", 3), ("extra", 2)]),
                    None,
                ),
            ),
        ];
        for (cypher, expected) in steps {
            if flush {
                db.flush().await?;
            }
            run(&db, cypher).await?;
            // Endpoints may be written with the edge; only its rows matter.
            let mut seen = std::mem::take(&mut *rows.lock());
            seen.retain(|r| r.label == "R");
            assert_eq!(seen, [expected], "flush {flush}: {cypher}");
        }
    }
    Ok(())
}

/// Each label's row carries the whole state; a label change carries none.
#[tokio::test]
async fn the_rows_of_one_vertex_agree() -> Result<()> {
    let db = declared_db().await?;
    run(&db, "CREATE (:V {x: 1})").await?;
    let rows = record(&db)?;
    run(&db, "MATCH (v:V) SET v:W, v.x = 2").await?;
    let update = |label| {
        row(
            NODE_UPDATE,
            label,
            &["x"],
            props(&[("x", 1)]),
            props(&[("x", 2)]),
        )
    };
    let mut seen = std::mem::take(&mut *rows.lock());
    seen.sort_by(|a, b| (a.kind, &a.label).cmp(&(b.kind, &b.label)));
    assert_eq!(
        seen,
        [
            update("V"),
            update("W"),
            row(LABEL_ADDED, "W", &[], None, None)
        ]
    );
    Ok(())
}

/// A write to a CRDT adds to it, so the state after the commit is the merge.
#[tokio::test]
async fn the_new_state_of_a_crdt_is_the_merged_one() -> Result<()> {
    let elements = |props: &Option<Props>| {
        let state: serde_json::Value = props.as_ref().expect("a state")["tags"].clone().into();
        let mut elements: Vec<String> =
            serde_json::from_value(state["d"]["elements"].clone()).expect("a set of texts");
        elements.sort_unstable();
        elements
    };
    for flush in [false, true] {
        // Both transactions below read and write the vertex.
        let config = UniConfig {
            ssi_enabled: false,
            ..UniConfig::default()
        };
        let db = declare(Uni::in_memory().config(config).build().await?).await?;
        run(
            &db,
            r#"CREATE (:V {tags: '{"t": "gs", "d": {"elements": ["a"]}}'})"#,
        )
        .await?;
        if flush {
            db.flush().await?;
        }
        let rows = record(&db)?;
        // Both are open at once: the second commits over the first.
        let first = db.session().tx().await?;
        let second = db.session().tx().await?;
        for (tx, element) in [(&first, "b"), (&second, "c")] {
            tx.execute(&format!(
                r#"MATCH (v:V) SET v.tags = '{{"t": "gs", "d": {{"elements": ["{element}"]}}}}'"#
            ))
            .await?;
        }
        first.commit().await?;
        second.commit().await?;
        let seen = std::mem::take(&mut *rows.lock());
        assert_eq!(seen.len(), 2, "flush {flush}: {seen:?}");
        assert_eq!(elements(&seen[0].new), ["a", "b"], "flush {flush}");
        assert_eq!(elements(&seen[1].old), ["a", "b"], "flush {flush}");
        assert_eq!(elements(&seen[1].new), ["a", "b", "c"], "flush {flush}");
        assert_eq!(seen[1].changed, Some(vec!["tags".to_owned()]));
    }
    Ok(())
}

/// A bulk load's rows and CDC's say the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_loads_and_cdc_carry_the_new_state() -> Result<()> {
    let db = declared_db().await?;
    let created = row(NODE_CREATE, "V", &["x"], None, props(&[("x", 7)]));

    let rows = record(&db)?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("V", vec![props(&[("x", 7)]).expect("some")])
        .await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(std::mem::take(&mut *rows.lock()), [created.clone()]);

    let cdc = attach_cdc(&db, "CREATE (:W {x: 0})").await?;
    run(&db, "CREATE (:V {x: 7})").await?;
    wait_for_batches(&cdc.delivered, 1).await;
    let delivered = cdc.delivered.lock().clone();
    let seen: Vec<Row> = delivered
        .iter()
        .flat_map(|batch| rows_of(&batch.mutations))
        .collect();
    assert_eq!(seen, [created]);
    Ok(())
}
