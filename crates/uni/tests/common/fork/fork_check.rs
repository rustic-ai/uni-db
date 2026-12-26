// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `Uni::check_forks`, and the error of a fork whose files are not there.
//!
//! A fork reads the files of the tables it was made from at the path the
//! store had then. Moving the store, copying it with a file tool, or losing a
//! file used to show as an internal error with a path in it, or not at all.

// Rust guideline compliant

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use uni_db::{DataType, ForkCheck, ForkState, IndexType, ScalarType, Session, Uni, UniError};

const PEOPLE: &str = "MATCH (p:Person) RETURN p.name AS name ORDER BY name";
const CITIES: &str = "MATCH (c:City) RETURN c.name AS name ORDER BY name";

/// A store at `path` with a fork `f` that inherits a person and a city, and a
/// fork of it, `nested`.
async fn build(path: &Path) -> Result<()> {
    let db = Uni::open(text(path)?).build().await?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .index("name", IndexType::Scalar(ScalarType::BTree))
        .label("City")
        .property("name", DataType::String)
        .apply()
        .await?;
    write(
        &db.session(),
        "CREATE (:Person {name: 'Ann'}), (:City {name: 'Rome'})",
    )
    .await?;
    db.flush().await?;
    // The index was declared over an empty table; have it cover the row.
    db.indexes().rebuild("Person", false).await?;
    let fork = db.session().fork("f").await?;
    write(&fork, "CREATE (:Person {name: 'Bo'})").await?;
    fork.flush().await?;
    let nested = fork.fork("nested").await?;
    drop(nested);
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

async fn write(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

fn text(path: &Path) -> Result<&str> {
    path.to_str().context("a UTF-8 path")
}

/// Opens as a program that only looks does: nothing repairs or pins anything.
async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(text(path)?).read_only().build().await?)
}

async fn names(session: &Session, query: &str) -> Result<Vec<String>, UniError> {
    let found = session.query(query).await?;
    found.rows().iter().map(|row| row.get("name")).collect()
}

async fn check(db: &Uni, fork: &str) -> Result<ForkCheck> {
    let mut checks = db.check_forks(Some(fork)).await?;
    assert_eq!(checks.len(), 1);
    Ok(checks.remove(0))
}

/// The state, tables and missing files of a `ForkDamaged` for `fork`.
fn damage(error: UniError, fork: &str) -> (ForkState, Vec<String>, usize) {
    match error {
        UniError::ForkDamaged {
            name,
            state,
            tables,
            missing,
        } => {
            assert_eq!(name, fork);
            (state, tables, missing)
        }
        other => panic!("expected ForkDamaged, got {other:?}"),
    }
}

async fn failed_open(db: &Uni, fork: &str) -> UniError {
    match db.session().fork(fork).await {
        Ok(_) => panic!("fork {fork} opened without its files"),
        Err(e) => e,
    }
}

fn table_dir(store: &Path, table: &str) -> PathBuf {
    store.join("storage").join(format!("{table}.lance"))
}

/// Deletes the files in `dir`, and fails if there are none.
fn empty(dir: &Path) -> Result<()> {
    let mut deleted = 0;
    for entry in std::fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))? {
        let path = entry?.path();
        if path.is_dir() {
            std::fs::remove_dir_all(path)?;
        } else {
            std::fs::remove_file(path)?;
        }
        deleted += 1;
    }
    anyhow::ensure!(deleted > 0, "{} held nothing", dir.display());
    Ok(())
}

fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_untouched_fork_is_sound() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    build(&store).await?;
    let db = open(&store).await?;

    let checks = db.check_forks(None).await?;
    let found: Vec<_> = checks.iter().map(|c| (c.name.as_str(), c.state)).collect();
    assert_eq!(
        found,
        [("f", ForkState::Sound), ("nested", ForkState::Sound)]
    );
    for check in &checks {
        // Not a check of nothing: every table is listed and kept.
        for table in ["vertices", "vertices_City", "vertices_Person"] {
            let found = check.tables.iter().find(|t| t.table == table);
            let found = found.with_context(|| format!("{table} of {}", check.name))?;
            assert!(found.pinned, "{table} of {}", check.name);
            assert_eq!(found.example, None);
        }
    }

    match db.check_forks(Some("absent")).await {
        Err(UniError::ForkNotFound { name }) => assert_eq!(name, "absent"),
        other => panic!("expected ForkNotFound, got {other:?}"),
    }
    db.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_moved_store_says_so_and_a_link_at_the_old_path_mends_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (old, new) = (dir.path().join("old"), dir.path().join("new"));
    build(&old).await?;
    std::fs::rename(&old, &new)?;

    let db = open(&new).await?;
    for fork in ["f", "nested"] {
        let found = check(&db, fork).await?;
        assert_eq!(found.state, ForkState::Moved, "{fork}");
        let error = failed_open(&db, fork).await;
        let message = error.to_string();
        assert!(message.contains("moved"), "{message}");
        let (state, tables, missing) = damage(error, fork);
        assert_eq!(state, ForkState::Moved);
        assert!(tables.contains(&"vertices".to_string()), "{tables:?}");
        assert!(missing > 0);
    }
    // The primary graph needs none of it.
    assert_eq!(names(&db.session(), PEOPLE).await?, ["Ann"]);
    db.shutdown().await?;

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&new, &old)?;
        let db = open(&new).await?;
        assert_eq!(check(&db, "f").await?.state, ForkState::Sound);
        let fork = db.session().fork("f").await?;
        assert_eq!(names(&fork, PEOPLE).await?, ["Ann", "Bo"]);
        drop(fork);
        db.shutdown().await?;

        // Under another spelling only the pins keep the files.
        for table in ["vertices", "vertices_City", "vertices_Person"] {
            empty(&table_dir(&new, table).join("_refs/tags"))?;
        }
        let db = open(&new).await?;
        for fork in ["f", "nested"] {
            assert_eq!(check(&db, fork).await?.state, ForkState::AtRisk, "{fork}");
        }
        // Nothing is missing yet.
        let fork = db.session().fork("nested").await?;
        assert_eq!(names(&fork, PEOPLE).await?, ["Ann", "Bo"]);
        drop(fork);
        db.shutdown().await?;
    }
    Ok(())
}

/// What a thread logs, as text.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Opens fork `f` of `db` and returns it with what was logged. The capture is
/// this thread's, so the test runs on the current-thread runtime.
async fn open_fork_logged(db: &Uni) -> Result<(Session, String)> {
    let log = Log::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || sink.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let fork = db.session().fork("f").await?;
    drop(guard);
    let logged = String::from_utf8(log.0.lock().expect("log").clone())?;
    Ok((fork, logged))
}

#[tokio::test]
async fn a_copied_store_reads_the_original_and_says_so() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (original, copy) = (dir.path().join("original"), dir.path().join("copy"));
    build(&original).await?;
    copy_dir(&original, &copy)?;

    let db = open(&original).await?;
    let (fork, logged) = open_fork_logged(&db).await?;
    assert!(!logged.contains("is a copy"), "{logged}");
    drop(fork);
    db.shutdown().await?;

    let db = open(&copy).await?;
    let found = check(&db, "f").await?;
    assert_eq!(found.state, ForkState::Copied);
    let vertices = found.tables.iter().find(|t| t.table == "vertices");
    let base = &vertices.context("vertices")?.base;
    assert!(base.contains("original"), "{base}");
    // Nothing fails, so the open has to say it.
    let (fork, logged) = open_fork_logged(&db).await?;
    assert!(logged.contains("this store is a copy"), "{logged}");
    assert_eq!(names(&fork, PEOPLE).await?, ["Ann", "Bo"]);
    drop(fork);
    db.shutdown().await?;

    // The original loses a table's files: the copy's fork reads those.
    empty(&table_dir(&original, "vertices_Person").join("data"))?;
    let db = open(&copy).await?;
    let fork = db.session().fork("f").await?;
    let error = names(&fork, PEOPLE).await.expect_err("the files are gone");
    let (state, tables, missing) = damage(error, "f");
    assert_eq!(state, ForkState::Copied);
    assert_eq!(tables, ["vertices_Person"]);
    assert!(missing > 0);
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_lost_file_fails_the_reads_that_need_it_and_no_other() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    build(&store).await?;
    empty(&table_dir(&store, "vertices_Person").join("data"))?;

    let db = open(&store).await?;
    for name in ["f", "nested"] {
        let found = check(&db, name).await?;
        assert_eq!(found.state, ForkState::Damaged, "{name}");
        for table in &found.tables {
            let damaged = table.table == "vertices_Person";
            assert_eq!(table.missing_files() > 0, damaged, "{table:?}");
            assert_eq!(table.example.is_some(), damaged, "{table:?}");
        }

        // It opens, and its other tables can be saved.
        let fork = db.session().fork(name).await?;
        assert_eq!(names(&fork, CITIES).await?, ["Rome"]);

        let error = names(&fork, PEOPLE).await.expect_err("the files are gone");
        let message = error.to_string();
        assert!(message.contains("cannot be restored"), "{message}");
        let (state, tables, missing) = damage(error, name);
        assert_eq!(state, ForkState::Damaged);
        assert_eq!(tables, ["vertices_Person"]);
        assert!(missing > 0);

        let streamed = match fork.query_with(PEOPLE).cursor().await {
            Ok(cursor) => cursor.collect_remaining().await.map(|_| ()),
            Err(e) => Err(e),
        };
        let error = streamed.expect_err("the files are gone");
        assert_eq!(damage(error, name).1, ["vertices_Person"]);
        drop(fork);
    }
    db.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_fork_without_its_vertices_does_not_open_and_says_why() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    build(&store).await?;
    let db = open(&store).await?;
    // The primary graph is open already; it reads the same files.
    empty(&table_dir(&store, "vertices").join("data"))?;

    let (state, tables, missing) = damage(failed_open(&db, "f").await, "f");
    assert_eq!(state, ForkState::Damaged);
    assert_eq!(tables, ["vertices"]);
    assert!(missing > 0);
    db.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_lost_index_loses_no_row() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    build(&store).await?;
    empty(&table_dir(&store, "vertices_Person").join("_indices"))?;

    let db = open(&store).await?;
    let found = check(&db, "f").await?;
    assert_eq!(found.state, ForkState::Damaged);
    let person = found.tables.iter().find(|t| t.table == "vertices_Person");
    let person = person.context("vertices_Person")?;
    assert_eq!(person.missing_files(), 0);
    assert!(!person.missing_indexes.is_empty());

    let fork = db.session().fork("f").await?;
    assert_eq!(names(&fork, PEOPLE).await?, ["Ann", "Bo"]);
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

/// A fork that wrote a table primary made later cut its branch and emptied
/// it: it needs none of primary's files, whatever its manifest still names.
#[tokio::test]
async fn an_emptied_table_needs_no_inherited_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    let db = Uni::open(text(&store)?).build().await?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .label("City")
        .property("name", DataType::String)
        .apply()
        .await?;
    write(&db.session(), "CREATE (:Person {name: 'Ann'})").await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    write(&db.session(), "CREATE (:City {name: 'Rome'})").await?;
    db.flush().await?;
    write(&fork, "CREATE (:City {name: 'Oslo'})").await?;
    fork.flush().await?;
    drop(fork);
    db.shutdown().await?;

    let cities = table_dir(&store, "vertices_City");
    empty(&cities.join("data"))?;
    if cities.join("_indices").exists() {
        empty(&cities.join("_indices"))?;
    }

    let db = open(&store).await?;
    let found = check(&db, "f").await?;
    assert_eq!(found.state, ForkState::Sound, "{found:?}");
    let listed = found.tables.iter().any(|t| t.table == "vertices_City");
    assert!(listed, "{found:?}");
    let fork = db.session().fork("f").await?;
    assert_eq!(names(&fork, CITIES).await?, ["Oslo"]);
    drop(fork);
    db.shutdown().await?;
    Ok(())
}
