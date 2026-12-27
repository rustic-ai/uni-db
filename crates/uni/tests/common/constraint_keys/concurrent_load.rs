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
use uni_db::{DataType, Uni, UniConfig, UniError, Value, Vid};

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

/// A database with two `:P`, and `[:E]` between them with or without declared
/// endpoints; the ids of the two.
pub(super) async fn pair(declared: bool, flushed: bool, ssi: bool) -> Result<(Uni, Vid, Vid)> {
    let config = UniConfig {
        ssi_enabled: ssi,
        ..Default::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    let ends: &[&str] = if declared { &["P"] } else { &[] };
    db.schema()
        .label("P")
        .property_nullable("k", DataType::Int64)
        .property_nullable("v", DataType::Int64)
        .done()
        .edge_type("E", ends, ends)
        .apply()
        .await?;
    write(&db, &["CREATE (:P {k: 1}), (:P {k: 2})"]).await?;
    if flushed {
        db.flush().await?;
    }
    let ids = rows(&db, "MATCH (n:P) RETURN id(n) ORDER BY n.k").await?;
    let [Value::Int(one), Value::Int(two)] = [ids[0][0].clone(), ids[1][0].clone()] else {
        anyhow::bail!("not ids: {ids:?}");
    };
    Ok((db, Vid::from(one as u64), Vid::from(two as u64)))
}

/// `[:P vertices, edges]` as stored; an edge needs both its vertices.
async fn stored(db: &Uni) -> Result<(usize, usize)> {
    db.flush().await?;
    Ok((
        rows(db, "MATCH (n:P) RETURN id(n)").await?.len(),
        rows(db, "MATCH ()-[r:E]->() RETURN id(r)").await?.len(),
    ))
}

pub(super) const DELETES: [&str; 2] = [
    "MATCH (n:P {k: 2}) DELETE n",
    "MATCH (n:P {k: 2}) DETACH DELETE n",
];

pub(super) fn serialization<E: std::fmt::Display>(e: &E) -> bool {
    format!("{e:#}").contains("Serialization conflict")
}

/// A vertex is deleted between a load's insert of an edge to it and the
/// load's commit: the load is refused.
#[tokio::test]
async fn a_load_is_refused_an_edge_to_a_vertex_deleted_meanwhile() -> Result<()> {
    let mut wrong = Vec::new();
    for case in 0..32 {
        let bit = |i: u32| case >> i & 1 == 1;
        let (declared, flushed, ssi, reversed) = (bit(0), bit(1), bit(2), bit(3));
        let delete = DELETES[usize::from(bit(4))];
        let (db, one, two) = pair(declared, flushed, ssi).await?;
        let host = db.session().tx().await?;
        // The constraint check is off in half of the cases: endpoints are not
        // part of it.
        let mut bulk = host.bulk_writer().validate_constraints(ssi).build()?;
        let (src, dst) = if reversed { (two, one) } else { (one, two) };
        bulk.insert_edges("E", vec![EdgeData::new(src, dst, HashMap::new())])
            .await?;
        write(&db, &[delete]).await?;
        let outcome = bulk.commit().await;
        let found = stored(&db).await?;
        if found != (1, 0) || !outcome.as_ref().is_err_and(serialization) {
            wrong.push(format!(
                "declared={declared} flushed={flushed} ssi={ssi} reversed={reversed} {delete}: \
                 {found:?} {:?}",
                outcome.map(|_| ())
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A load commits an edge to a vertex a transaction has already deleted for
/// itself: the transaction is refused.
#[tokio::test]
async fn a_transaction_cannot_delete_a_vertex_a_load_joined_meanwhile() -> Result<()> {
    let mut wrong = Vec::new();
    for case in 0..16 {
        let bit = |i: u32| case >> i & 1 == 1;
        let (declared, flushed, ssi) = (bit(0), bit(1), bit(2));
        let delete = DELETES[usize::from(bit(3))];
        let (db, one, two) = pair(declared, flushed, ssi).await?;
        let tx = db.session().tx().await?;
        tx.execute(delete).await?;
        let host = db.session().tx().await?;
        let mut bulk = host.bulk_writer().build()?;
        bulk.insert_edges("E", vec![EdgeData::new(one, two, HashMap::new())])
            .await?;
        bulk.commit().await?;
        let outcome = tx.commit().await;
        let found = stored(&db).await?;
        if found != (2, 1) || !outcome.as_ref().is_err_and(serialization) {
            wrong.push(format!(
                "declared={declared} flushed={flushed} ssi={ssi} {delete}: {found:?} {:?}",
                outcome.map(|_| ())
            ));
        }
        // One begun now sees the edge, and takes it along.
        write(&db, &[DELETES[1]]).await?;
        let found = stored(&db).await?;
        if found != (1, 0) {
            wrong.push(format!("deleted after the load: {found:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Between two transactions, the edge is refused once the vertex is deleted.
#[tokio::test]
async fn a_transaction_is_refused_an_edge_to_a_vertex_deleted_meanwhile() -> Result<()> {
    for case in 0..8 {
        let bit = |i: u32| case >> i & 1 == 1;
        let (declared, flushed) = (bit(0), bit(1));
        let delete = DELETES[usize::from(bit(2))];
        let (db, ..) = pair(declared, flushed, true).await?;
        let edge = db.session().tx().await?;
        edge.execute("MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[:E]->(b)")
            .await?;
        write(&db, &[delete]).await?;
        assert!(
            edge.commit().await.is_err(),
            "{declared} {flushed} {delete}"
        );
        assert_eq!(stored(&db).await?, (1, 0), "{declared} {flushed} {delete}");
    }
    Ok(())
}

/// Only the deletion of a vertex the load joins conflicts: not a write to it,
/// not the deletion of another, not a second load that joins it, and nothing
/// once the load is discarded.
#[tokio::test]
async fn a_load_holds_its_edges_vertices_against_deletion_alone() -> Result<()> {
    let (db, one, two) = pair(false, true, true).await?;
    write(&db, &["CREATE (:P {k: 3})"]).await?;
    let host = db.session().tx().await?;
    let edge = || vec![EdgeData::new(one, two, HashMap::new())];
    let mut discarded = host.bulk_writer().build()?;
    discarded.insert_edges("E", edge()).await?;
    let mut first = host.bulk_writer().build()?;
    first.insert_edges("E", edge()).await?;
    let mut second = host.bulk_writer().build()?;
    second.insert_edges("E", edge()).await?;
    write(
        &db,
        &[
            "MATCH (n:P {k: 3}) DELETE n",
            "MATCH (n:P {k: 2}) SET n.x = 1",
        ],
    )
    .await?;
    first.commit().await?;
    second.commit().await?;
    discarded.abort().await?;
    assert_eq!(stored(&db).await?, (2, 2));
    let mut withdrawn = host.bulk_writer().build()?;
    withdrawn.insert_edges("E", edge()).await?;
    let tx = db.session().tx().await?;
    tx.execute(DELETES[1]).await?;
    withdrawn.abort().await?;
    tx.commit().await?;
    assert_eq!(stored(&db).await?, (1, 0));
    Ok(())
}

/// Keys are held against a load, and by it, without conflict detection too.
#[tokio::test]
async fn a_load_and_a_commit_do_not_share_a_key_without_conflict_detection() -> Result<()> {
    let mut wrong = Vec::new();
    for load_first in [false, true] {
        let (db, ..) = pair(false, false, false).await?;
        let schema = db.storage();
        let schema = schema.schema_manager();
        schema.add_constraint(unique("p_k", ConstraintTarget::Label("P".into())))?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:P {v: 9})").await?;
        let host = db.session().tx().await?;
        let mut bulk = host.bulk_writer().build()?;
        let row = HashMap::from([("v".to_string(), Value::Int(9))]);
        bulk.insert_vertices("P", vec![row]).await?;
        let second = if load_first {
            bulk.commit().await?;
            tx.commit().await.map(|_| ()).map_err(|e| e.to_string())
        } else {
            tx.commit().await?;
            bulk.commit().await.map(|_| ()).map_err(|e| e.to_string())
        };
        let found = rows(&db, "MATCH (n:P {v: 9}) RETURN id(n)").await?.len();
        if found != 1 || second.is_ok() {
            wrong.push(format!(
                "load first={load_first}: {found} holders, {second:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
