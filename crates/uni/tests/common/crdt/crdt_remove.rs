// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Removing a CRDT property removes it: it reads as null, a later write starts
//! from empty, and no merge, replay, flush or compaction of older state brings
//! it back.

// Rust guideline compliant

use std::path::Path;

use anyhow::Result;
use uni_common::core::schema::CrdtType;
use uni_crdt::{Crdt, GCounter};
use uni_db::{DataType, PromotePattern, Session, Transaction, Uni, UniConfig, Value};

use crate::constraint_keys::write;

const FIND: [(&str, &str); 2] = [
    ("vertex", "MATCH (x:N {k: 1})"),
    ("edge", "MATCH (:N)-[x:R {k: 1}]->(:M)"),
];

const REMOVALS: [&str; 4] = [
    "REMOVE x.c",
    "SET x.c = null",
    "SET x += {c: null}",
    "SET x = {k: 1}",
];

fn counter(actor: &str) -> Value {
    let mut c = GCounter::new();
    c.increment(actor, 1);
    serde_json::to_value(Crdt::GCounter(c))
        .expect("a counter serializes")
        .into()
}

async fn declare(db: &Uni) -> Result<()> {
    db.schema()
        .label("N")
        .property("k", DataType::Int64)
        .property_nullable("c", DataType::Crdt(CrdtType::GCounter))
        .label("M")
        .edge_type("R", &["N"], &["M"])
        .property("k", DataType::Int64)
        .property_nullable("c", DataType::Crdt(CrdtType::GCounter))
        .apply()
        .await?;
    Ok(())
}

async fn run(tx: &Transaction, cypher: &str, actor: &str) -> Result<()> {
    tx.execute_with(cypher)
        .param("c", counter(actor))
        .run()
        .await?;
    Ok(())
}

async fn commit(session: &Session, cypher: &str, actor: &str) -> Result<()> {
    let tx = session.tx().await?;
    run(&tx, cypher, actor).await?;
    tx.commit().await?;
    Ok(())
}

const CREATE: &str = "CREATE (:N {k: 1, c: $c})-[:R {k: 1, c: $c}]->(:M)";

/// Which of the actors `old` and `new` every read of `x.c` shows; `-` for a
/// null.
async fn seen(session: &Session, find: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for read in [
        "RETURN x.c AS c",
        "RETURN properties(x).c AS c",
        "WITH x ORDER BY x.k RETURN x.c AS c",
        "WITH collect(x) AS xs UNWIND xs AS y RETURN y.c AS c",
    ] {
        let result = session.query(&format!("{find} {read}")).await?;
        anyhow::ensure!(result.rows().len() == 1, "{read}: {:?}", result.rows());
        let value = &result.rows()[0].values()[0];
        let text = format!("{value:?}");
        let actors: Vec<&str> = ["old", "new"]
            .into_iter()
            .filter(|a| text.contains(a))
            .collect();
        out.push(if value.is_null() {
            "-".to_string()
        } else {
            actors.join("+")
        });
    }
    out.dedup();
    Ok(out)
}

/// Records what `session` shows, where it is not `want`.
async fn expect(
    session: &Session,
    find: &str,
    want: &str,
    at: &str,
    wrong: &mut Vec<String>,
) -> Result<()> {
    let got = seen(session, find).await?;
    if got != [want] {
        wrong.push(format!("{at}: {got:?}, want {want}"));
    }
    Ok(())
}

fn verdict(wrong: &[String]) {
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Where the state is when it is removed.
const LAYERS: [&str; 4] = ["same transaction", "main buffer", "flushed", "compacted"];

/// A removed counter stays removed, wherever its state was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_crdt_reads_as_null() -> Result<()> {
    let mut wrong = Vec::new();
    for layer in LAYERS {
        let db = Uni::in_memory().build().await?;
        declare(&db).await?;
        let session = db.session();
        // One vertex and one edge for each way to remove.
        let at_k = |s: &str, k: usize| s.replace("k: 1", &format!("k: {k}"));
        let mut tx = session.tx().await?;
        for k in 0..REMOVALS.len() {
            run(&tx, &at_k(CREATE, k), "old").await?;
        }
        if layer != "same transaction" {
            tx.commit().await?;
            if layer != "main buffer" {
                db.flush().await?;
            }
            if layer == "compacted" {
                write(&db, &["VACUUM"]).await?;
            }
            tx = session.tx().await?;
        }
        for (k, removal) in REMOVALS.iter().enumerate() {
            for (_, find) in FIND {
                run(&tx, &at_k(&format!("{find} {removal}"), k), "old").await?;
            }
        }
        tx.commit().await?;
        for stage in ["removed", "flushed", "compacted"] {
            match stage {
                "flushed" => db.flush().await?,
                "compacted" => write(&db, &["VACUUM"]).await?,
                _ => {}
            }
            for (k, removal) in REMOVALS.iter().enumerate() {
                for (kind, find) in FIND {
                    let at = format!("{kind}, {removal}, in {layer}, {stage}");
                    expect(&session, &at_k(find, k), "-", &at, &mut wrong).await?;
                }
            }
        }
    }
    verdict(&wrong);
    Ok(())
}

/// A counter written after its removal starts from empty, in the removing
/// transaction, in the same buffer and after a flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_after_a_removal_starts_from_empty() -> Result<()> {
    let mut wrong = Vec::new();
    for layer in LAYERS {
        for refill in ["same transaction", "same buffer", "after a flush"] {
            let db = Uni::in_memory().build().await?;
            declare(&db).await?;
            let session = db.session();
            let mut tx = session.tx().await?;
            run(&tx, CREATE, "old").await?;
            if layer != "same transaction" {
                tx.commit().await?;
                if layer != "main buffer" {
                    db.flush().await?;
                }
                if layer == "compacted" {
                    write(&db, &["VACUUM"]).await?;
                }
                tx = session.tx().await?;
            }
            for (_, find) in FIND {
                run(&tx, &format!("{find} REMOVE x.c"), "old").await?;
            }
            if refill != "same transaction" {
                tx.commit().await?;
                if refill == "after a flush" {
                    db.flush().await?;
                }
                tx = session.tx().await?;
            }
            for (_, find) in FIND {
                run(&tx, &format!("{find} SET x.c = $c"), "new").await?;
            }
            tx.commit().await?;
            for stage in ["written", "flushed", "compacted"] {
                match stage {
                    "flushed" => db.flush().await?,
                    "compacted" => write(&db, &["VACUUM"]).await?,
                    _ => {}
                }
                for (kind, find) in FIND {
                    let at = format!("{kind}, in {layer}, refilled in {refill}, {stage}");
                    expect(&session, find, "new", &at, &mut wrong).await?;
                }
            }
        }
    }
    verdict(&wrong);
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> Result<()> {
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

/// A crash replays the write-ahead log over the stored state; a clean close
/// reopens it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_survives_replay_and_reopen() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        for (refill, want) in [
            (None, "-"),
            (Some("same transaction"), "new"),
            (Some("later"), "new"),
        ] {
            let dir = tempfile::tempdir()?;
            let live = dir.path().join("live");
            let db = Uni::open(live.to_str().expect("utf-8")).build().await?;
            declare(&db).await?;
            let session = db.session();
            commit(&session, CREATE, "old").await?;
            if flushed {
                db.flush().await?;
            }
            for (_, find) in FIND {
                let mut tx = session.tx().await?;
                run(&tx, &format!("{find} REMOVE x.c"), "old").await?;
                if refill == Some("later") {
                    tx.commit().await?;
                    tx = session.tx().await?;
                }
                if refill.is_some() {
                    run(&tx, &format!("{find} SET x.c = $c"), "new").await?;
                }
                tx.commit().await?;
            }
            let crashed = dir.path().join("crashed");
            copy_tree(&live, &crashed)?;
            drop(session);
            db.shutdown().await?;
            for path in [&live, &crashed] {
                let how = path
                    .file_name()
                    .expect("a name")
                    .to_string_lossy()
                    .into_owned();
                let db = Uni::open(path.to_str().expect("utf-8")).build().await?;
                for (kind, find) in FIND {
                    let at = |stage: &str| {
                        format!(
                            "{kind}, {how}, state flushed {flushed}, refill {refill:?}, {stage}"
                        )
                    };
                    expect(&db.session(), find, want, &at("opened"), &mut wrong).await?;
                }
                db.flush().await?;
                write(&db, &["VACUUM"]).await?;
                for (kind, find) in FIND {
                    let at = format!(
                        "{kind}, {how}, state flushed {flushed}, refill {refill:?}, compacted"
                    );
                    expect(&db.session(), find, want, &at, &mut wrong).await?;
                }
                db.shutdown().await?;
            }
        }
    }
    verdict(&wrong);
    Ok(())
}

/// A fork removes a counter it inherited; primary keeps its own until the
/// fork is promoted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_on_a_fork() -> Result<()> {
    let mut wrong = Vec::new();
    for (refill, want) in [(false, "-"), (true, "new")] {
        let dir = tempfile::tempdir()?;
        let db = Uni::open(dir.path().to_str().expect("utf-8"))
            .config(UniConfig {
                disable_fork_sweeper: true,
                disable_fork_index_builder: true,
                ..UniConfig::default()
            })
            .build()
            .await?;
        declare(&db).await?;
        let session = db.session();
        commit(&session, CREATE, "old").await?;
        db.flush().await?;
        let fork = session.fork("f").await?;
        for (kind, find) in FIND {
            commit(&fork, &format!("{find} REMOVE x.c"), "old").await?;
            if refill {
                commit(&fork, &format!("{find} SET x.c = $c"), "new").await?;
            }
            let at = format!("{kind}, fork, refill {refill}");
            expect(&fork, find, want, &at, &mut wrong).await?;
        }
        fork.flush().await?;
        for (kind, find) in FIND {
            let at = format!("{kind}, fork flushed, refill {refill}");
            expect(&fork, find, want, &at, &mut wrong).await?;
        }
        drop(fork);
        let fork = session.fork("f").await?;
        let child = fork.fork("g").await?;
        for (kind, find) in FIND {
            let at = |who: &str| format!("{kind}, {who}, refill {refill}");
            expect(&fork, find, want, &at("fork reopened"), &mut wrong).await?;
            expect(&child, find, want, &at("child fork"), &mut wrong).await?;
            expect(&session, find, "old", &at("primary"), &mut wrong).await?;
        }
        db.shutdown().await?;
    }
    verdict(&wrong);
    Ok(())
}

/// Promoting an edited vertex carries its removal to primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_removal() -> Result<()> {
    use uni_db::api::fork_diff::PromoteOptions;
    let mut wrong = Vec::new();
    for (refill, want) in [(false, "-"), (true, "new")] {
        for flushed in [false, true] {
            let db = Uni::in_memory().build().await?;
            declare(&db).await?;
            let session = db.session();
            commit(&session, "CREATE (:N {k: 1, ext_id: 'n1', c: $c})", "old").await?;
            if flushed {
                db.flush().await?;
            }
            let find = FIND[0].1;
            let fork = session.fork("f").await?;
            commit(&fork, &format!("{find} REMOVE x.c"), "old").await?;
            if refill {
                commit(&fork, &format!("{find} SET x.c = $c"), "new").await?;
            }
            drop(fork);
            let report = db
                .promote_from_fork_with_options(
                    "f",
                    &[PromotePattern::label("N")],
                    &PromoteOptions::with_upsert(),
                )
                .await?;
            for stage in ["promoted", "flushed", "compacted"] {
                match stage {
                    "flushed" => db.flush().await?,
                    "compacted" => write(&db, &["VACUUM"]).await?,
                    _ => {}
                }
                let at = format!(
                    "{stage}, primary flushed {flushed}, refill {refill}, {} updated",
                    report.vertices_updated
                );
                expect(&session, find, want, &at, &mut wrong).await?;
            }
        }
    }
    verdict(&wrong);
    Ok(())
}

/// A transaction that read the counter before its removal committed cannot
/// bring the removed state back: it fails, or it leaves only its own addition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_increment_does_not_undo_a_removal() -> Result<()> {
    let mut wrong = Vec::new();
    for ssi_enabled in [true, false] {
        for flushed in [false, true] {
            for rotated in [false, true] {
                // Without conflict detection nothing remembers a removal once
                // its buffer is flushed: the late write then replaces it, as
                // the last write of any other property does.
                if !ssi_enabled && rotated {
                    continue;
                }
                for (kind, find) in FIND {
                    let db = Uni::in_memory()
                        .config(UniConfig {
                            ssi_enabled,
                            ..UniConfig::default()
                        })
                        .build()
                        .await?;
                    declare(&db).await?;
                    let session = db.session();
                    commit(&session, CREATE, "old").await?;
                    if flushed {
                        db.flush().await?;
                    }
                    let other = db.session();
                    let late = other.tx().await?;
                    run(&late, &format!("{find} SET x.c = $c"), "new").await?;
                    commit(&session, &format!("{find} REMOVE x.c"), "old").await?;
                    if rotated {
                        db.flush().await?;
                    }
                    let committed = late.commit().await.is_ok();
                    db.flush().await?;
                    let got = seen(&session, find).await?;
                    if got.iter().any(|g| g.contains("old")) {
                        wrong.push(format!(
                            "{kind}, ssi {ssi_enabled}, state flushed {flushed}, removal \
                             flushed {rotated}, committed {committed}: {got:?}"
                        ));
                    }
                }
            }
        }
    }
    verdict(&wrong);
    Ok(())
}
