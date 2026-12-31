// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `COPY … WITH {..}` and `BACKUP … WITH {..}` refuse options they do not read.
//!
//! COPY read `delimiter` and `header` and dropped every other key; a string
//! `header: 'false'` read as true, a multi-character delimiter was cut to its
//! first byte, and Parquet ignored every option. BACKUP to a local path
//! dropped its options, and an object-store destination passed a misspelled
//! key on to the client, which ignores unknown keys.

use anyhow::Result;
use uni_db::Uni;

use super::text;

async fn run(db: &Uni, stmt: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

async fn open() -> Result<(Uni, tempfile::TempDir)> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE LABEL Person (name STRING)").await?;
    run(&db, "CREATE (:Person {name: 'Ann'})").await?;
    Ok((db, tempfile::tempdir()?))
}

#[tokio::test]
async fn copy_refuses_an_unknown_option() -> Result<()> {
    let (db, dir) = open().await?;
    let out = dir.path().join("people.csv");
    let err = db
        .session()
        .run(format!(
            "COPY Person TO '{}' WITH {{delimeter: ';'}}",
            crate::paths::slashed(&out)
        ))
        .await
        .expect_err("a misspelled COPY option must be refused");
    assert!(text(&err).contains("delimeter"), "{}", text(&err));
    assert!(!out.exists(), "a refused COPY writes nothing");
    Ok(())
}

#[tokio::test]
async fn copy_refuses_wrong_typed_and_malformed_options() -> Result<()> {
    let (db, dir) = open().await?;
    let out = dir.path().join("people.csv");
    for opts in [
        "{header: 'false'}",
        "{delimiter: ';;'}",
        "{delimiter: 1}",
        "{header: true, headers: true}",
        "{format: 1}",
    ] {
        let err = db
            .session()
            .run(format!(
                "COPY Person TO '{}' WITH {opts}",
                crate::paths::slashed(&out)
            ))
            .await
            .expect_err("a malformed COPY option must be refused");
        let _ = text(&err);
        assert!(!out.exists(), "{opts}: a refused COPY writes nothing");
    }
    Ok(())
}

#[tokio::test]
async fn copy_refuses_csv_options_for_parquet() -> Result<()> {
    let (db, dir) = open().await?;
    let out = dir.path().join("people.parquet");
    let err = db
        .session()
        .run(format!(
            "COPY Person TO '{}' WITH {{delimiter: ';'}}",
            crate::paths::slashed(&out)
        ))
        .await
        .expect_err("a CSV option on a Parquet COPY must be refused");
    let msg = text(&err);
    assert!(msg.contains("delimiter") && msg.contains("csv"), "{msg}");
    Ok(())
}

#[tokio::test]
async fn copy_refuses_endpoint_columns_for_a_label() -> Result<()> {
    let (db, dir) = open().await?;
    let src = dir.path().join("in.csv");
    std::fs::write(&src, "name\nBea\n")?;
    let err = run(
        &db,
        &format!(
            "COPY Person FROM '{}' WITH {{src_col: 'a'}}",
            crate::paths::slashed(&src)
        ),
    )
    .await
    .expect_err("an edge endpoint option on a label import must be refused");
    assert!(text(&err).contains("src_col"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn copy_honours_its_csv_options() -> Result<()> {
    let (db, dir) = open().await?;
    let out = dir.path().join("people.csv");
    db.session()
        .run(format!(
            "COPY Person TO '{}' WITH {{delimiter: ';', header: false}}",
            crate::paths::slashed(&out)
        ))
        .await?;
    let written = std::fs::read_to_string(&out)?;
    assert!(!written.contains("name"), "no header row: {written:?}");
    assert!(written.contains(';'), "semicolon-delimited: {written:?}");
    Ok(())
}

#[tokio::test]
async fn backup_to_a_local_path_refuses_options() -> Result<()> {
    let (db, dir) = open().await?;
    let dest = dir.path().join("backup");
    let err = db
        .session()
        .run(format!(
            "BACKUP TO '{}' WITH {{aws_region: 'eu-west-1'}}",
            crate::paths::slashed(&dest)
        ))
        .await
        .expect_err("a local backup takes no storage options");
    assert!(text(&err).contains("aws_region"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn backup_to_an_object_store_refuses_an_unknown_option() -> Result<()> {
    let (db, _dir) = open().await?;
    let err = db
        .session()
        .run("BACKUP TO 's3://bucket/prefix' WITH {aws_regoin: 'eu-west-1', aws_region: 'eu-west-1'}")
        .await
        .expect_err("a misspelled storage option must be refused");
    assert!(text(&err).contains("aws_regoin"), "{}", text(&err));
    Ok(())
}
