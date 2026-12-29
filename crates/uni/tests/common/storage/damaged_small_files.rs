// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An open with a damaged file gives the right answers or names the file.
//!
//! Besides its tables a store has files of its own: catalogs, manifests, logs,
//! allocators, declarations. After a power loss, or a copy that broke off, one
//! may be empty, cut or hold something else. Then an open must
//!
//! - not panic,
//! - answer as before, or fail with an error that names the file, so that its
//!   owner knows what to restore,
//! - and, if it succeeded, accept a commit that the next open still has.
//!
//! The files are listed from the store, so a new kind of file is covered
//! without a change here.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use uni_db::{DataType, Session, Uni, UniConfig};

/// Nothing is flushed or compacted unless a test asks for it.
fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config
}

async fn open(path: &Path) -> uni_db::Result<Uni> {
    Uni::open(path.display().to_string())
        .config(config())
        .build()
        .await
}

async fn run(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// A store with a function, a trigger, a job, a rule, a snapshot and a fork,
/// closed without a flush: primary and the fork have two commits in their logs.
async fn make(path: &Path) -> Result<()> {
    let db = open(path).await?;
    db.schema()
        .label("P")
        .property("n", DataType::String)
        .edge_type("R", &["P"], &["P"])
        .apply()
        .await?;
    let session = db.session();
    run(&session, "CREATE (:P {n: 'f1'})-[:R]->(:P {n: 'f2'})").await?;
    db.flush().await?;
    for statement in [
        r#"CALL uni.plugin.declareFunction('d.twice', '$x * 2', 'int', '["x"]')"#,
        "CALL uni.plugin.declareTrigger('d.trg', 'CREATE ON :Never', 'CREATE (:Log)')",
        "CALL uni.periodic.schedule('uni.system.ttl_sweep', 'periodic', '3600')",
    ] {
        run(&session, statement).await?;
    }
    db.rules()
        .register("CREATE RULE far AS MATCH (a:P)-[:R]->(b:P) YIELD KEY a, KEY b")
        .await?;
    db.flush().await?;
    db.create_snapshot("snap").await?;
    let fork = session.fork("fk").await?;
    run(&fork, "CREATE (:P {n: 'kf'})").await?;
    fork.flush().await?;
    run(&fork, "CREATE (:P {n: 'ku1'})").await?;
    run(&fork, "CREATE (:P {n: 'ku2'})").await?;
    run(&session, "CREATE (:P {n: 'u1'})").await?;
    run(&session, "CREATE (:P {n: 'u2'})").await?;
    drop((fork, session));
    drop(db);
    Ok(())
}

/// An answer, or the error in its place.
type Answer = std::result::Result<String, String>;

/// The names of all `P`, in order.
async fn names(session: &Session) -> uni_db::Result<String> {
    let result = session
        .query("MATCH (v:P) RETURN v.n AS n ORDER BY v.n")
        .await?;
    let mut names = Vec::new();
    for row in result.rows() {
        names.push(row.get::<String>("n")?);
    }
    Ok(names.join(" "))
}

async fn number(session: &Session, query: &str) -> uni_db::Result<String> {
    let result = session.query(query).await?;
    Ok(result.rows()[0].get::<i64>("c")?.to_string())
}

/// Opens the store, asks it for all [`make`] put in, and commits a vertex
/// `add` to primary, and to the fork if that opens.
async fn use_store(
    path: PathBuf,
    add: &'static str,
) -> uni_db::Result<BTreeMap<&'static str, Answer>> {
    let db = open(&path).await?;
    let session = db.session();
    let mut answers = BTreeMap::new();
    let mut put = |of, answer: uni_db::Result<String>| {
        answers.insert(of, answer.map_err(|e| e.to_string()));
    };
    put("vertices", names(&session).await);
    for (of, query) in [
        (
            "relationships",
            "MATCH (:P)-[r:R]->(:P) RETURN count(r) AS c",
        ),
        ("function", "RETURN d.twice(4) AS c"),
        (
            "declarations",
            "CALL uni.plugin.listDeclared() YIELD active WHERE active RETURN count(*) AS c",
        ),
        (
            "jobs",
            "CALL uni.periodic.list() YIELD qname WHERE qname = 'uni.system.ttl_sweep' \
             RETURN count(*) AS c",
        ),
    ] {
        put(of, number(&session, query).await);
    }
    put("rules", Ok(db.rules().list().join(" ")));
    // Not how many: every open may publish one.
    put(
        "snapshots",
        db.list_snapshots().await.map(|_| "listed".to_owned()),
    );
    let fork = session.fork("fk").await;
    match &fork {
        Ok(fork) => put("fork", names(fork).await),
        Err(e) => {
            answers.insert("fork", Err(e.to_string()));
        }
    }
    for session in [Some(&session), fork.as_ref().ok()].into_iter().flatten() {
        let tx = session.tx().await?;
        tx.execute(&format!("CREATE (:P {{n: '{add}'}})")).await?;
        tx.commit().await?;
    }
    Ok(answers)
}

/// [`use_store`], with a panic as an error that names no file.
async fn attempt(
    path: &Path,
    add: &'static str,
) -> std::result::Result<BTreeMap<&'static str, Answer>, String> {
    match tokio::spawn(use_store(path.to_path_buf(), add)).await {
        Ok(answers) => answers.map_err(|e| e.to_string()),
        Err(panic) => Err(format!("a panic: {panic}")),
    }
}

/// The files below `dir`, those of the tables left out.
fn files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if !path.is_dir() {
            found.push(path);
        } else if path.extension().is_none_or(|e| e != "lance") {
            found.extend(files(&path)?);
        }
    }
    found.sort();
    Ok(found)
}

fn copy(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let path = entry?.path();
        let target = to.join(path.file_name().context("a name")?);
        if path.is_dir() {
            copy(&path, &target)?;
        } else {
            std::fs::copy(&path, &target)?;
        }
    }
    Ok(())
}

/// Whether `file` is the last segment of a log. What it holds was never
/// acknowledged if it is damaged, so the commit in it may be gone.
fn is_log_tail(file: &Path, all: &[PathBuf]) -> bool {
    file.extension().is_some_and(|e| e == "wal")
        && all
            .iter()
            .filter(|other| other.parent() == file.parent())
            .filter(|other| other.extension().is_some_and(|e| e == "wal"))
            .max()
            .is_some_and(|last| last == file)
}

/// Whether an open that lost `file` may give `got` for `answer`.
///
/// A damaged list of jobs is reported in the log and in a gauge, and the open
/// goes on without them: they are declared again by the program that uses the
/// store, and what decides over writes is not among them.
fn may_be(file: &Path, all: &[PathBuf], answer: &str, got: &str) -> bool {
    if file.ends_with("_system/background_jobs.json") {
        return answer == "jobs";
    }
    // Without the last commit.
    is_log_tail(file, all)
        && matches!(
            (answer, got),
            ("vertices", "f1 f2 u1") | ("fork", "f1 f2 kf ku1")
        )
}

/// Damages each file in turn, and collects each open that breaks the rules
/// above.
async fn damage_each(damage: impl Fn(&[u8]) -> Vec<u8>) -> Result<()> {
    let dir = tempfile::tempdir()?;
    // Every copy is used at this path: a fork's tables hold it.
    let (path, original) = (dir.path().join("db"), dir.path().join("original"));
    make(&path).await?;
    copy(&path, &original)?;
    let reset = || -> Result<()> {
        std::fs::remove_dir_all(&path)?;
        copy(&original, &path)
    };

    let sound = attempt(&path, "n1").await.map_err(anyhow::Error::msg)?;
    for (of, want) in [
        ("vertices", "f1 f2 u1 u2"),
        ("relationships", "1"),
        ("function", "8"),
        ("declarations", "2"),
        ("jobs", "1"),
        ("rules", "far"),
        ("snapshots", "listed"),
        ("fork", "f1 f2 kf ku1 ku2"),
    ] {
        ensure!(
            sound[of].as_deref() == Ok(want),
            "premise: {of}: {:?}",
            sound[of]
        );
    }
    reset()?;

    let all = files(&path)?;
    ensure!(all.len() > 15, "premise: few files: {all:?}");
    let mut wrong = Vec::new();
    for file in &all {
        let bytes = std::fs::read(file)?;
        let damaged = damage(&bytes);
        if damaged == bytes {
            continue;
        }
        let shown = file.strip_prefix(&path)?.display();
        let name = file
            .file_name()
            .and_then(|name| name.to_str())
            .context("utf-8 name")?;
        std::fs::write(file, damaged)?;
        match attempt(&path, "n1").await {
            Err(error) if error.contains(name) => {}
            Err(error) => wrong.push(format!("{shown}: the open: {error}")),
            Ok(first) => {
                for (of, got) in &first {
                    let right = match got {
                        Ok(text) => *got == sound[of] || may_be(file, &all, of, text),
                        Err(error) => error.contains(name),
                    };
                    if !right {
                        wrong.push(format!("{shown}: {of}: {got:?}, want {:?}", sound[of]));
                    }
                }
                match attempt(&path, "n2").await {
                    Err(error) => {
                        wrong.push(format!("{shown}: the open after a commit: {error}"));
                    }
                    Ok(second) => {
                        for (of, got) in &second {
                            let right = match (&first[of], got) {
                                (Ok(before), Ok(after)) if matches!(*of, "vertices" | "fork") => {
                                    let mut want: Vec<&str> = before.split(' ').collect();
                                    want.push("n1");
                                    want.sort_unstable();
                                    after.split(' ').collect::<Vec<_>>() == want
                                }
                                (Ok(before), Ok(after)) => before == after,
                                (Err(_), Err(error)) => error.contains(name),
                                _ => false,
                            };
                            if !right {
                                wrong.push(format!(
                                    "{shown}: {of} after a commit: {got:?}, before {:?}",
                                    first[of]
                                ));
                            }
                        }
                    }
                }
            }
        }
        reset()?;
    }
    assert!(
        wrong.is_empty(),
        "{} of {} files:\n{}",
        wrong.len(),
        all.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_with_an_empty_file_is_right_or_names_it() -> Result<()> {
    damage_each(|_| Vec::new()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_with_half_a_file_is_right_or_names_it() -> Result<()> {
    damage_each(|bytes| bytes[..bytes.len() / 2].to_vec()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_with_garbage_in_a_file_is_right_or_names_it() -> Result<()> {
    damage_each(|_| b"{\"trunc".to_vec()).await
}

/// One manifest that cannot be read made the whole list fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_older_manifest_does_not_hide_the_others() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    db.schema()
        .label("P")
        .property("n", DataType::String)
        .apply()
        .await?;
    let mut snapshots = Vec::new();
    for name in ["a", "b", "c"] {
        run(&db.session(), &format!("CREATE (:P {{n: '{name}'}})")).await?;
        db.flush().await?;
        snapshots.push(db.create_snapshot(name).await?);
    }
    let listed = |manifests: Vec<uni_common::core::snapshot::SnapshotManifest>| {
        let mut ids: Vec<String> = manifests.into_iter().map(|m| m.snapshot_id).collect();
        ids.sort();
        ids
    };
    let mut want = listed(db.list_snapshots().await?);
    for id in &snapshots {
        ensure!(want.contains(id), "premise: {id} in {want:?}");
    }
    want.retain(|id| *id != snapshots[0]);
    let older = format!("storage/catalog/manifests/{}.json", snapshots[0]);
    std::fs::write(dir.path().join(older), b"{\"trunc")?;
    db.shutdown().await?;

    let db = open(dir.path()).await?;
    let got = listed(db.list_snapshots().await?);
    for id in &want {
        assert!(got.contains(id), "{id} in {got:?}");
    }
    assert!(!got.contains(&snapshots[0]), "{got:?}");
    db.shutdown().await?;
    Ok(())
}
