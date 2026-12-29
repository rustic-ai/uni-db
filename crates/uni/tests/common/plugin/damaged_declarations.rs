// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The stored declarations of functions and triggers are data, not code.
//!
//! An open installs what `_system/declared_plugins.json` holds. A file it
//! cannot read stopped it with a panic about the built-in functions; an empty
//! one, which no write leaves, passed for a store without declarations. A
//! store opened without its triggers and functions writes wrong data, so both
//! must be refused, by an error that names the file. One entry that no longer
//! fits is another matter: it is inactive, and the open goes on.

// Rust guideline compliant

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use uni_db::Uni;

/// The file of the declarations of the store at `path`.
fn file(path: &Path) -> PathBuf {
    path.join("_system/declared_plugins.json")
}

/// Opens the store; a panic is the error `a panic: ..`.
async fn open(path: &Path, read_only: bool) -> std::result::Result<Uni, String> {
    let builder = Uni::open(path.display().to_string());
    let builder = if read_only {
        builder.read_only()
    } else {
        builder
    };
    match tokio::spawn(async move { builder.build().await }).await {
        Ok(opened) => opened.map_err(|e| e.to_string()),
        Err(panic) => Err(format!("a panic: {panic}")),
    }
}

/// A store with the functions `d.twice` and `d.thrice`.
async fn with_functions(path: &Path) -> Result<()> {
    let db = Uni::open(path.display().to_string()).build().await?;
    for (name, factor) in [("twice", 2), ("thrice", 3)] {
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            r#"CALL uni.plugin.declareFunction('d.{name}', '$x * {factor}', 'int', '["x"]')"#
        ))
        .await?;
        tx.commit().await?;
    }
    db.shutdown().await?;
    Ok(())
}

/// Changes the stored declaration of `d.twice`.
fn change_twice(path: &Path, change: impl Fn(&mut serde_json::Value)) -> Result<()> {
    let mut stored: serde_json::Value = serde_json::from_slice(&std::fs::read(file(path))?)?;
    let twice = stored
        .as_array_mut()
        .context("a list of declarations")?
        .iter_mut()
        .find(|entry| entry["qname"] == "d.twice")
        .context("the declaration of d.twice")?;
    change(twice);
    std::fs::write(file(path), serde_json::to_vec_pretty(&stored)?)?;
    Ok(())
}

/// The names of the declarations that are active, or that are not.
async fn declared(db: &Uni, active: bool) -> Result<Vec<String>> {
    let result = db
        .session()
        .query(
            "CALL uni.plugin.listDeclared() YIELD qname, active \
             RETURN qname, active ORDER BY qname",
        )
        .await?;
    let mut names = Vec::new();
    for row in result.rows() {
        if row.get::<bool>("active")? == active {
            names.push(row.get::<String>("qname")?);
        }
    }
    Ok(names)
}

async fn assert_refused(damage: impl Fn(&[u8]) -> Vec<u8>) -> Result<()> {
    let mut wrong = Vec::new();
    for read_only in [false, true] {
        let dir = tempfile::tempdir()?;
        with_functions(dir.path()).await?;
        let damaged = damage(&std::fs::read(file(dir.path()))?);
        std::fs::write(file(dir.path()), &damaged)?;
        match open(dir.path(), read_only).await {
            Ok(_) => wrong.push(format!("read-only: {read_only}: opened")),
            Err(error)
                if error.contains("declared_plugins.json") && !error.starts_with("a panic") => {}
            Err(error) => wrong.push(format!("read-only: {read_only}: {error}")),
        }
        if std::fs::read(file(dir.path()))? != damaged {
            wrong.push(format!("read-only: {read_only}: the file was changed"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_a_file_of_declarations_is_refused_by_name() -> Result<()> {
    assert_refused(|bytes| bytes[..bytes.len() / 2].to_vec()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn garbage_for_declarations_is_refused_by_name() -> Result<()> {
    assert_refused(|_| b"not json".to_vec()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_file_of_declarations_is_refused_by_name() -> Result<()> {
    assert_refused(|_| Vec::new()).await
}

/// The control: a store that never had a declaration has no such file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_without_declarations_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    Uni::open(dir.path().display().to_string())
        .build()
        .await?
        .shutdown()
        .await?;
    assert!(!file(dir.path()).exists(), "premise");
    for read_only in [false, true] {
        let db = open(dir.path(), read_only)
            .await
            .map_err(anyhow::Error::msg)?;
        assert!(declared(&db, true).await?.is_empty());
        drop(db);
    }
    Ok(())
}

/// A body an earlier release accepted and this one does not parse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declaration_that_no_longer_parses_is_inactive() -> Result<()> {
    for read_only in [false, true] {
        let dir = tempfile::tempdir()?;
        with_functions(dir.path()).await?;
        change_twice(dir.path(), |twice| twice["body"] = "$x * * (".into())?;
        let db = open(dir.path(), read_only)
            .await
            .map_err(anyhow::Error::msg)?;
        assert_eq!(declared(&db, false).await?, ["d.twice"], "inactive");
        assert_eq!(declared(&db, true).await?, ["d.thrice"], "active");
        let nine = db.session().query("RETURN d.thrice(3) AS r").await?;
        assert_eq!(nine.rows()[0].get::<i64>("r")?, 9);
        drop(db);
    }
    Ok(())
}

/// An open that finds a declaration inactive records that, but only one that
/// may write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_open_records_no_inactive_declaration() -> Result<()> {
    let dir = tempfile::tempdir()?;
    with_functions(dir.path()).await?;
    // An earlier release let a declaration take the name of a built-in.
    change_twice(dir.path(), |twice| twice["qname"] = "toUpper".into())?;
    let before = std::fs::read(file(dir.path()))?;

    let db = open(dir.path(), true).await.map_err(anyhow::Error::msg)?;
    assert_eq!(declared(&db, false).await?, ["toUpper"], "inactive");
    drop(db);
    assert!(
        std::fs::read(file(dir.path()))? == before,
        "a read-only open changed the declarations"
    );

    // The control: a writable open records it.
    let db = open(dir.path(), false).await.map_err(anyhow::Error::msg)?;
    db.shutdown().await?;
    assert!(
        std::fs::read(file(dir.path()))? != before,
        "a writable open records the inactive declaration"
    );
    Ok(())
}
