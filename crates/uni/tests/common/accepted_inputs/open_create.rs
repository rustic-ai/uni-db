// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `Uni::create` / `Uni::open_existing` check for a database, not a directory.
//!
//! The checks ran only for local paths and `file://` URIs, and asked whether
//! the directory existed: `open_existing` on an empty directory created a
//! database there, `create` refused an empty directory, and neither check ran
//! for an object-store URI (see `hybrid_localstack_e2e` for those).

use anyhow::Result;
use uni_db::{Uni, UniError};

use super::text;

#[tokio::test]
async fn open_existing_refuses_an_empty_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let err = Uni::open_existing(dir.path().to_string_lossy())
        .build()
        .await
        .err()
        .expect("an empty directory holds no database");
    assert!(
        matches!(err, UniError::NotFound { .. }),
        "expected NotFound, got {err:?}"
    );
    assert!(
        std::fs::read_dir(dir.path())?.next().is_none(),
        "a refused open must write nothing"
    );
    Ok(())
}

#[tokio::test]
async fn open_existing_refuses_an_empty_directory_by_file_uri() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = url::Url::from_file_path(dir.path())
        .expect("an absolute path")
        .to_string();
    let err = Uni::open_existing(uri)
        .build()
        .await
        .err()
        .expect("an empty directory holds no database");
    assert!(
        matches!(err, UniError::NotFound { .. }),
        "expected NotFound, got {err:?}"
    );
    Ok(())
}

#[tokio::test]
async fn open_existing_refuses_a_missing_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let err = Uni::open_existing(dir.path().join("nope").to_string_lossy())
        .build()
        .await
        .err()
        .expect("a missing directory holds no database");
    assert!(matches!(err, UniError::NotFound { .. }), "{err:?}");
    Ok(())
}

#[tokio::test]
async fn open_existing_opens_a_database() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    drop(Uni::create(path.to_string_lossy()).build().await?);
    let db = Uni::open_existing(path.to_string_lossy()).build().await?;
    db.session().query("RETURN 1 AS x").await?;
    Ok(())
}

#[tokio::test]
async fn create_accepts_an_empty_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Uni::create(dir.path().to_string_lossy()).build().await?;
    db.session().query("RETURN 1 AS x").await?;
    Ok(())
}

#[tokio::test]
async fn create_refuses_an_existing_database() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    drop(Uni::create(path.to_string_lossy()).build().await?);
    let err = Uni::create(path.to_string_lossy())
        .build()
        .await
        .err()
        .expect("create over a database must be refused");
    assert!(text(&err).contains("already exists"), "{}", text(&err));
    Ok(())
}
