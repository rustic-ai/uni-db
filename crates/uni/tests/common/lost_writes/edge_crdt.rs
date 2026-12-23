// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! CRDT properties of edges merge with their stored state, as a vertex's do.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::schema::CrdtType;
use uni_crdt::{Crdt, GCounter, GSet, LWWMap, LWWRegister, ORSet, Rga, VCRegister, VectorClock};
use uni_db::api::bulk::EdgeData;
use uni_db::{DataType, PromotePattern, Session, Uni, UniConfig, Value};

use super::{scalar, write};

/// A counter on an edge merges with its stored
/// value wherever that is, as a counter on a vertex does.
#[tokio::test]
async fn edge_counters_merge_in_every_layer() -> Result<()> {
    let counter = |actor: &str, n: u64| -> Result<Value> {
        let mut c = GCounter::new();
        c.increment(actor, n);
        Ok(serde_json::to_value(Crdt::GCounter(c))?.into())
    };
    let mut wrong = Vec::new();
    for layer in [
        "main buffer",
        "same transaction",
        "pending buffer",
        "flushed",
    ] {
        for (what, set, read) in [
            (
                "vertex (control)",
                "MATCH (n:N) SET n.c = $c",
                "MATCH (n:N) RETURN n.c",
            ),
            (
                "edge",
                "MATCH (:N)-[r:R]->() SET r.c = $c",
                "MATCH (:N)-[r:R]->() RETURN r.c",
            ),
        ] {
            let db = Uni::in_memory().build().await?;
            db.schema()
                .label("N")
                .property("c", DataType::Crdt(CrdtType::GCounter))
                .label("M")
                .edge_type("R", &["N"], &["M"])
                .property("c", DataType::Crdt(CrdtType::GCounter))
                .apply()
                .await?;
            let tx = db.session().tx().await?;
            tx.execute_with("CREATE (:N {c: $c})-[:R {c: $c}]->(:M)")
                .param("c", counter("a", 10)?)
                .run()
                .await?;
            let tx = if layer == "same transaction" {
                tx
            } else {
                tx.commit().await?;
                match layer {
                    "pending buffer" => {
                        let writer = db.writer().expect("writer");
                        let next = writer.l0_manager.get_current().read().current_version + 1;
                        let _pending = writer.l0_manager.begin_flush(next, None);
                    }
                    "flushed" => db.flush().await?,
                    _ => {}
                }
                db.session().tx().await?
            };
            tx.execute_with(set)
                .param("c", counter("b", 20)?)
                .run()
                .await?;
            tx.commit().await?;
            for stage in ["written", "flushed", "compacted"] {
                match stage {
                    // A hand-rotated buffer cannot be flushed.
                    _ if stage != "written" && layer == "pending buffer" => break,
                    "flushed" => db.flush().await?,
                    "compacted" => write(&db, &["VACUUM"]).await?,
                    _ => {}
                }
                let got = format!("{:?}", scalar(&db, read).await?);
                if !(got.contains("Int(10)") && got.contains("Int(20)")) {
                    wrong.push(format!("{what}, stored in {layer}, then {stage}: {got}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "want both increments\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// The edge property of each CRDT type, with a stored state holding the mark
/// `first`, a later written state holding `second`, and the marks their merge
/// must show.
fn states() -> Vec<(&'static str, CrdtType, Crdt, Crdt, &'static [&'static str])> {
    let json = |s: &str| serde_json::Value::from(s);
    let both: &'static [&'static str] = &["first", "second"];
    let mut out = Vec::new();
    let counter = |actor: &str, n| {
        let mut c = GCounter::new();
        c.increment(actor, n);
        Crdt::GCounter(c)
    };
    out.push((
        "gc",
        CrdtType::GCounter,
        counter("first", 10),
        counter("second", 20),
        both,
    ));
    let set = |e: &str| {
        let mut s = GSet::new();
        s.add(e.to_string());
        Crdt::GSet(s)
    };
    out.push(("gs", CrdtType::GSet, set("first"), set("second"), both));
    let orset = |e: &str| {
        let mut s = ORSet::new();
        s.add(e.to_string());
        Crdt::ORSet(s)
    };
    out.push(("os", CrdtType::ORSet, orset("first"), orset("second"), both));
    // The later statement carries the older write, so it must not win.
    out.push((
        "lr",
        CrdtType::LWWRegister,
        Crdt::LWWRegister(LWWRegister::new(json("first"), 200)),
        Crdt::LWWRegister(LWWRegister::new(json("second"), 100)),
        &["first"],
    ));
    let map = |k: &str| {
        let mut m = LWWMap::new();
        m.put(k.to_string(), json(k), 100);
        Crdt::LWWMap(m)
    };
    out.push(("lm", CrdtType::LWWMap, map("first"), map("second"), both));
    let rga = |e: &str| {
        let mut r = Rga::new();
        r.insert(None, e.to_string(), 100).expect("insert at head");
        Crdt::Rga(r)
    };
    out.push(("rg", CrdtType::Rga, rga("first"), rga("second"), both));
    let clock = |actor: &str| {
        let mut c = VectorClock::new();
        c.increment(actor);
        Crdt::VectorClock(c)
    };
    out.push((
        "vc",
        CrdtType::VectorClock,
        clock("first"),
        clock("second"),
        both,
    ));
    let register = |v: &str| Crdt::VCRegister(VCRegister::new(json(v), v));
    out.push((
        "vr",
        CrdtType::VCRegister,
        register("first"),
        register("second"),
        both,
    ));
    out
}

fn value_of(c: &Crdt) -> Result<Value> {
    Ok(serde_json::to_value(c)?.into())
}

/// `(statement, edge key)`: one way to write a relationship's properties. In
/// each, `$p` is the map of the second states.
const WRITES: &[(&str, i64)] = &[
    (
        "MATCH (:N)-[r:R {k: 1}]->(:M) SET r.gc = $p.gc, r.gs = $p.gs, r.os = $p.os, \
         r.lr = $p.lr, r.lm = $p.lm, r.rg = $p.rg, r.vc = $p.vc, r.vr = $p.vr",
        1,
    ),
    ("MATCH (:N)-[r:R {k: 2}]->(:M) SET r += $p", 2),
    ("MATCH (:N)-[r:R {k: 3}]->(:M) SET r = $p, r.k = 3", 3),
    (
        "MATCH (a:N), (b:M) MERGE (a)-[r:R {k: 4}]->(b) ON MATCH SET r += $p",
        4,
    ),
    // Two statements of one transaction, the second touching nothing new.
    (
        "MATCH (:N)-[r:R {k: 5}]->(:M) SET r += $p SET r.note = 'x'",
        5,
    ),
];

async fn declare(db: &Uni) -> Result<()> {
    let mut edge = db
        .schema()
        .label("N")
        .property("k", DataType::Int64)
        .label("M")
        .property("k", DataType::Int64)
        .edge_type("R", &["N"], &["M"])
        .property_nullable("k", DataType::Int64)
        .property_nullable("note", DataType::String);
    for (name, ty, ..) in states() {
        edge = edge.property_nullable(name, DataType::Crdt(ty));
    }
    edge.apply().await?;
    Ok(())
}

fn first_states() -> Result<HashMap<String, Value>> {
    states()
        .iter()
        .map(|(name, _, first, ..)| Ok(((*name).to_string(), value_of(first)?)))
        .collect()
}

fn second_states() -> Result<HashMap<String, Value>> {
    states()
        .iter()
        .map(|(name, _, _, second, _)| Ok(((*name).to_string(), value_of(second)?)))
        .collect()
}

/// Create one `(:N)-[:R {k}]->(:M)` per write in [`WRITES`], holding the first
/// states, and flush.
async fn seed(db: &Uni) -> Result<()> {
    declare(db).await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {k: 0}), (:M {k: 0})").await?;
    for (_, k) in WRITES {
        tx.execute_with("MATCH (a:N), (b:M) CREATE (a)-[r:R {k: $k}]->(b) SET r += $p")
            .param("k", *k)
            .param("p", Value::Map(first_states()?))
            .run()
            .await?;
    }
    tx.commit().await?;
    db.flush().await?;
    Ok(())
}

async fn write_second_states(session: &Session) -> Result<()> {
    for (statement, _) in WRITES {
        let tx = session.tx().await?;
        tx.execute_with(statement)
            .param("p", Value::Map(second_states()?))
            .run()
            .await?;
        tx.commit().await?;
    }
    Ok(())
}

/// Append to `wrong` every edge property of `session` that lost a mark.
async fn check(session: &Session, stage: &str, wrong: &mut Vec<String>) -> Result<()> {
    for (_, k) in WRITES {
        for (name, _, _, _, marks) in states() {
            // Through the property, and through the whole relationship.
            for read in [
                format!("MATCH (:N)-[r:R {{k: {k}}}]->(:M) RETURN r.{name}"),
                format!("MATCH (:N)-[r:R {{k: {k}}}]->(:M) RETURN properties(r).{name}"),
            ] {
                let result = session.query(&read).await?;
                let got = format!(
                    "{:?}",
                    result.rows().iter().map(|r| r.values()).collect::<Vec<_>>()
                );
                for mark in marks {
                    if result.rows().len() != 1 || !got.contains(mark) {
                        wrong.push(format!("{stage}: {read}: no '{mark}' in {got}"));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Every CRDT type, written every way, keeps the state a flushed edge holds:
/// unflushed, flushed, compacted and reopened.
#[tokio::test]
async fn every_crdt_type_on_a_flushed_edge_keeps_its_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path").to_string();
    let db = Uni::open(&path).build().await?;
    seed(&db).await?;
    write_second_states(&db.session()).await?;
    let mut wrong = Vec::new();
    check(&db.session(), "written", &mut wrong).await?;
    db.flush().await?;
    check(&db.session(), "flushed", &mut wrong).await?;
    write(&db, &["VACUUM"]).await?;
    check(&db.session(), "compacted", &mut wrong).await?;
    db.shutdown().await?;
    let db = Uni::open(&path).build().await?;
    check(&db.session(), "reopened", &mut wrong).await?;
    assert!(
        wrong.is_empty(),
        "{} lost\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// The same when the write reaches storage through a WAL replay, after a
/// first and a second flush of the replayed buffer.
#[tokio::test]
async fn edge_crdts_survive_wal_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("live");
    let db = Uni::open(path.to_str().expect("utf-8 path"))
        .build()
        .await?;
    seed(&db).await?;
    write_second_states(&db.session()).await?;
    // A crash: the files as they are, without the shutdown flush.
    let crashed = dir.path().join("crashed");
    copy_tree(&path, &crashed)?;
    db.shutdown().await?;
    let db = Uni::open(crashed.to_str().expect("utf-8 path"))
        .build()
        .await?;
    let mut wrong = Vec::new();
    check(&db.session(), "replayed", &mut wrong).await?;
    db.flush().await?;
    check(&db.session(), "replayed, flushed", &mut wrong).await?;
    write(&db, &["VACUUM"]).await?;
    check(&db.session(), "replayed, compacted", &mut wrong).await?;
    assert!(
        wrong.is_empty(),
        "{} lost\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A fork's write merges with the state it inherited from primary, which
/// keeps its own; promoting the fork's edges carries the merged state.
#[tokio::test]
async fn edge_crdts_merge_on_a_fork() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed(&db).await?;
    let session = db.session();
    let mut wrong = Vec::new();
    {
        let fork = session.fork("f").await?;
        write_second_states(&fork).await?;
        check(&fork, "fork, written", &mut wrong).await?;
        fork.flush().await?;
        check(&fork, "fork, flushed", &mut wrong).await?;
    }
    {
        let fork = session.fork("f").await?;
        check(&fork, "fork, reopened", &mut wrong).await?;
    }
    let on_primary = format!(
        "{:?}",
        scalar(&db, "MATCH (:N)-[r:R {k: 1}]->(:M) RETURN r.gc").await?
    );
    assert!(!on_primary.contains("second"), "leaked: {on_primary}");

    db.promote_from_fork("f", &[PromotePattern::edge_type("R")])
        .await?;
    for (_, k) in WRITES {
        let read = format!("MATCH (:N)-[r:R {{k: {k}}}]->(:M) RETURN r.gc");
        let got = format!("{:?}", super::rows(&db, &read).await?);
        if !(got.contains("first") && got.contains("second")) {
            wrong.push(format!("promoted: {read}: {got}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} lost\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Bulk-loaded edges are staged straight to storage, so the first `SET` on one
/// always merges with a flushed state.
#[tokio::test]
async fn edge_crdts_merge_with_bulk_loaded_state() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    declare(&db).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let props = |k: i64| HashMap::from([("k".to_string(), Value::Int(k))]);
    let a = bulk.insert_vertices("N", vec![props(0)]).await?[0];
    let b = bulk.insert_vertices("M", vec![props(0)]).await?[0];
    let mut edges = Vec::new();
    for (_, k) in WRITES {
        let mut p = first_states()?;
        p.extend(props(*k));
        edges.push(EdgeData::new(a, b, p));
    }
    bulk.insert_edges("R", edges).await?;
    bulk.commit().await?;
    tx.commit().await?;
    write_second_states(&db.session()).await?;
    let mut wrong = Vec::new();
    check(&db.session(), "written", &mut wrong).await?;
    db.flush().await?;
    check(&db.session(), "flushed", &mut wrong).await?;
    assert!(
        wrong.is_empty(),
        "{} lost\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Without conflict detection, two transactions that both add to a counter
/// keep both additions although a flush rotated the buffer between their
/// commits: on an edge as on a vertex.
#[tokio::test]
async fn edge_counters_merge_across_a_rotation_between_commits() -> Result<()> {
    let mut wrong = Vec::new();
    for (what, set, read) in [
        (
            "vertex (control)",
            "MATCH (n:N) SET n.c = $c",
            "MATCH (n:N) RETURN n.c",
        ),
        (
            "edge",
            "MATCH (:N)-[r:R]->() SET r.c = $c",
            "MATCH (:N)-[r:R]->() RETURN r.c",
        ),
    ] {
        let db = Uni::in_memory()
            .config(UniConfig {
                ssi_enabled: false,
                ..UniConfig::default()
            })
            .build()
            .await?;
        db.schema()
            .label("N")
            .property("c", DataType::Crdt(CrdtType::GCounter))
            .label("M")
            .edge_type("R", &["N"], &["M"])
            .property("c", DataType::Crdt(CrdtType::GCounter))
            .apply()
            .await?;
        let counter = |actor: &str| {
            let mut c = GCounter::new();
            c.increment(actor, 1);
            value_of(&Crdt::GCounter(c))
        };
        let tx = db.session().tx().await?;
        tx.execute_with("CREATE (:N {c: $c})-[:R {c: $c}]->(:M)")
            .param("c", counter("seed")?)
            .run()
            .await?;
        tx.commit().await?;
        db.flush().await?;
        let (one, two) = (db.session().tx().await?, db.session().tx().await?);
        for (tx, actor) in [(&one, "one"), (&two, "two")] {
            tx.execute_with(set)
                .param("c", counter(actor)?)
                .run()
                .await?;
        }
        one.commit().await?;
        let writer = db.writer().expect("writer");
        let next = writer.l0_manager.get_current().read().current_version + 1;
        let _pending = writer.l0_manager.begin_flush(next, None);
        two.commit().await?;
        // Readers join the buffers; a flush stores the current one's row whole,
        // so that row has to hold the joined state too.
        let row = {
            let l0 = writer.l0_manager.get_current();
            let l0 = l0.read();
            if what == "edge" {
                format!("{:?}", l0.edge_properties.values().collect::<Vec<_>>())
            } else {
                format!("{:?}", l0.vertex_properties.values().collect::<Vec<_>>())
            }
        };
        let read = format!("{:?}", scalar(&db, read).await?);
        for (place, got) in [("read", read), ("to be flushed", row)] {
            for actor in ["seed", "one", "two"] {
                if !got.contains(actor) {
                    wrong.push(format!("{what}, {place}: no '{actor}' in {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The merge with the stored state applies to written values only: a `REMOVE`
/// on a flushed edge is not turned back into the state it removed.
#[tokio::test]
async fn removing_a_flushed_edge_crdt_is_not_undone_by_the_merge() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed(&db).await?;
    write(&db, &["MATCH (:N)-[r:R {k: 1}]->(:M) REMOVE r.gc"]).await?;
    db.flush().await?;
    let read = "MATCH (:N)-[r:R {k: 1}]->(:M) RETURN r.gc";
    assert_eq!(scalar(&db, read).await?, Value::Null);
    Ok(())
}

/// Counters written round after round, flushed each time, lose none: the merge
/// reads the state as stored, not a copy cached before the last flush.
#[tokio::test]
async fn repeated_set_and_flush_keeps_every_increment() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed(&db).await?;
    let mut expected = vec!["first".to_string()];
    for round in 0..4 {
        let actor = format!("round{round}");
        let mut c = GCounter::new();
        c.increment(&actor, 1);
        let tx = db.session().tx().await?;
        tx.execute_with("MATCH (:N)-[r:R {k: 1}]->(:M) SET r.gc = $c")
            .param("c", value_of(&Crdt::GCounter(c))?)
            .run()
            .await?;
        tx.commit().await?;
        db.flush().await?;
        expected.push(actor);
        let read = "MATCH (:N)-[r:R {k: 1}]->(:M) RETURN r.gc";
        let got = format!("{:?}", scalar(&db, read).await?);
        for actor in &expected {
            assert!(got.contains(actor), "round {round}: no '{actor}' in {got}");
        }
    }
    Ok(())
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}
