// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A bulk load and whatever commits beside it never both store one key.
//!
//! Each side checks its rows when they are written, and neither sees the
//! other's until it commits.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::schema::ConstraintTarget;
use uni_db::{BulkWriter, EdgeData};
use uni_db::{DataType, Uni, UniError, Value, Vid};

use super::{rows, unique, write};

/// What holds the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Vertex,
    Edge,
    ExtId,
}

const KINDS: [Kind; 3] = [Kind::Vertex, Kind::Edge, Kind::ExtId];

impl Kind {
    /// A statement that stores an entity holding `v`.
    fn create(self, v: i64) -> String {
        match self {
            Kind::Vertex => format!("CREATE (:P {{v: {v}}})"),
            Kind::Edge => format!("MATCH (h:Hub) CREATE (h)-[:R {{v: {v}}}]->(h)"),
            Kind::ExtId => format!("CREATE (:P {{ext_id: 'e{v}'}})"),
        }
    }

    /// The entities holding `v`.
    async fn holders(self, db: &Uni, v: i64) -> Result<usize> {
        let query = match self {
            Kind::Vertex => format!("MATCH (n:P {{v: {v}}}) RETURN id(n)"),
            Kind::Edge => format!("MATCH (:Hub)-[r:R {{v: {v}}}]->() RETURN id(r)"),
            Kind::ExtId => format!("MATCH (n:P) WHERE n.ext_id = 'e{v}' RETURN id(n)"),
        };
        Ok(rows(db, &query).await?.len())
    }
}

/// A database with a UNIQUE `v` on `:P` and `[:R]`, and the vertex the edges
/// loop on.
async fn database() -> Result<(Uni, Vid)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Hub")
        .done()
        .label("P")
        .property_nullable("v", DataType::Int64)
        .done()
        .edge_type("R", &["Hub"], &["Hub"])
        .property_nullable("v", DataType::Int64)
        .apply()
        .await?;
    let schema = db.storage();
    let schema = schema.schema_manager();
    schema.add_constraint(unique("p_v", ConstraintTarget::Label("P".into())))?;
    schema.add_constraint(unique("r_v", ConstraintTarget::EdgeType("R".into())))?;
    write(&db, &["CREATE (:Hub)"]).await?;
    db.flush().await?;
    let hub = rows(&db, "MATCH (h:Hub) RETURN id(h)").await?;
    let Value::Int(hub) = hub[0][0] else {
        anyhow::bail!("not an id: {:?}", hub[0][0]);
    };
    Ok((db, Vid::from(u64::try_from(hub)?)))
}

/// Loads the entities holding `keys` with `bulk`.
async fn insert(bulk: &mut BulkWriter, kind: Kind, hub: Vid, keys: &[i64]) -> Result<()> {
    let int = |v: &i64| HashMap::from([("v".to_string(), Value::Int(*v))]);
    match kind {
        Kind::Vertex => {
            bulk.insert_vertices("P", keys.iter().map(int).collect::<Vec<_>>())
                .await?;
        }
        Kind::Edge => {
            let edges = keys.iter().map(|v| EdgeData::new(hub, hub, int(v)));
            bulk.insert_edges("R", edges.collect()).await?;
        }
        Kind::ExtId => {
            let ids = keys
                .iter()
                .map(|v| HashMap::from([("ext_id".to_string(), Value::String(format!("e{v}")))]));
            bulk.insert_vertices("P", ids.collect::<Vec<_>>()).await?;
        }
    }
    Ok(())
}

fn is_conflict(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref::<UniError>(),
        Some(UniError::ConstraintConflict { .. })
    )
}

/// The transaction commits between the load's insert and its commit.
#[tokio::test]
async fn a_load_is_refused_a_key_a_transaction_committed_meanwhile() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        for flushed in [false, true] {
            let (db, hub) = database().await?;
            let host = db.session().tx().await?;
            let mut bulk = host.bulk_writer().batch_size(2).build()?;
            insert(&mut bulk, kind, hub, &[1, 2, 3]).await?;
            write(&db, &[&kind.create(2)]).await?;
            if flushed {
                db.flush().await?;
            }
            let outcome = bulk.commit().await;
            let holders = kind.holders(&db, 2).await?;
            let refused = outcome.as_ref().is_err_and(is_conflict);
            if holders != 1 || !refused {
                wrong.push(format!(
                    "{kind:?} flushed={flushed}: {holders} holders, {outcome:?}"
                ));
            }
            // Nothing of the refused load is stored, and its keys are free.
            write(&db, &[&kind.create(3)]).await?;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The load commits between the transaction's write and its commit.
#[tokio::test]
async fn a_transaction_is_refused_a_key_a_load_committed_meanwhile() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        let (db, hub) = database().await?;
        let tx = db.session().tx().await?;
        tx.execute(&kind.create(2)).await?;
        let host = db.session().tx().await?;
        let mut bulk = host.bulk_writer().build()?;
        insert(&mut bulk, kind, hub, &[1, 2, 3]).await?;
        bulk.commit().await?;
        let outcome = tx.commit().await;
        let holders = kind.holders(&db, 2).await?;
        if holders != 1 || !matches!(outcome, Err(UniError::ConstraintConflict { .. })) {
            wrong.push(format!("{kind:?}: {holders} holders, {outcome:?}"));
        }
        // A transaction begun now sees the load: its refusal is final.
        let late = write(&db, &[&kind.create(3)]).await;
        if !late.as_ref().is_err_and(|e| !is_conflict(e)) {
            wrong.push(format!("{kind:?}, begun after the load: {late:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Two loads hold one key: the first to commit keeps it.
#[tokio::test]
async fn the_second_of_two_loads_is_refused_the_shared_key() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        let (db, hub) = database().await?;
        let host = db.session().tx().await?;
        let mut first = host.bulk_writer().build()?;
        let mut second = host.bulk_writer().build()?;
        insert(&mut first, kind, hub, &[1, 2]).await?;
        insert(&mut second, kind, hub, &[2, 3]).await?;
        first.commit().await?;
        let outcome = second.commit().await;
        let holders = kind.holders(&db, 2).await?;
        if holders != 1 || !outcome.as_ref().is_err_and(is_conflict) {
            wrong.push(format!("{kind:?}: {holders} holders, {outcome:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Only a shared key conflicts, and a discarded load holds none.
#[tokio::test]
async fn unrelated_keys_and_discarded_loads_do_not_conflict() -> Result<()> {
    for kind in KINDS {
        let (db, hub) = database().await?;
        let tx = db.session().tx().await?;
        tx.execute(&kind.create(10)).await?;
        let host = db.session().tx().await?;
        for keys in [[10, 11], [12, 13]] {
            let mut discarded = host.bulk_writer().build()?;
            insert(&mut discarded, kind, hub, &keys).await?;
            if keys[0] == 10 {
                discarded.abort().await?;
            }
        }
        let mut bulk = host.bulk_writer().build()?;
        insert(&mut bulk, kind, hub, &[1, 2]).await?;
        // A key whose batch was refused is not the load's.
        write(&db, &[&kind.create(20)]).await?;
        assert!(insert(&mut bulk, kind, hub, &[20, 21]).await.is_err());
        write(&db, &[&kind.create(21)]).await?;
        bulk.commit().await?;
        tx.commit().await?;
        for v in [1, 2, 10, 20, 21] {
            assert_eq!(kind.holders(&db, v).await?, 1, "{kind:?} {v}");
        }
    }
    Ok(())
}
