// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `UniBuilder::schema_file` loads the file; `load_schema` decodes it strictly.
//!
//! The builder stored the path and nothing read it, so the documented "load
//! schema from JSON on init" never happened. `Uni::load_schema` decoded the
//! file with the catalog's lenient decoder, so a misspelled key in a
//! hand-written file was dropped.

use anyhow::Result;
use uni_db::{DataType, Uni};

use super::text;

/// A schema JSON holding label `Person (name STRING)`, as the catalog writes it.
async fn person_schema_json() -> Result<serde_json::Value> {
    let source = Uni::in_memory().build().await?;
    source
        .schema()
        .label("Person")
        .property("name", DataType::String)
        .apply()
        .await?;
    Ok(serde_json::to_value(&*source.schema_manager().schema())?)
}

fn write_json(dir: &std::path::Path, value: &serde_json::Value) -> Result<std::path::PathBuf> {
    let path = dir.join("schema.json");
    std::fs::write(&path, serde_json::to_vec_pretty(value)?)?;
    Ok(path)
}

#[tokio::test]
async fn schema_file_is_loaded_at_build() -> Result<()> {
    let files = tempfile::tempdir()?;
    let path = write_json(files.path(), &person_schema_json().await?)?;

    let db = Uni::in_memory().schema_file(&path).build().await?;

    let schema = db.schema_manager().schema();
    assert!(
        schema.labels.contains_key("Person"),
        "label from the schema file is missing: {:?}",
        schema.labels.keys().collect::<Vec<_>>()
    );
    assert!(
        schema
            .properties
            .get("Person")
            .is_some_and(|p| p.contains_key("name")),
        "property from the schema file is missing"
    );
    Ok(())
}

#[tokio::test]
async fn schema_file_that_does_not_exist_fails_the_build() -> Result<()> {
    let files = tempfile::tempdir()?;
    let err = Uni::in_memory()
        .schema_file(files.path().join("missing.json"))
        .build()
        .await
        .err()
        .expect("a schema file that cannot be read must fail the build");
    assert!(text(&err).contains("missing.json"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn schema_file_on_a_read_only_handle_is_refused() -> Result<()> {
    let files = tempfile::tempdir()?;
    let path = write_json(files.path(), &person_schema_json().await?)?;
    let dir = tempfile::tempdir()?;
    let store = dir.path().join("db");
    drop(Uni::open(store.to_string_lossy()).build().await?);

    let err = Uni::open(store.to_string_lossy())
        .read_only()
        .schema_file(&path)
        .build()
        .await
        .err()
        .expect("a read-only handle cannot load a schema file");
    let msg = text(&err);
    assert!(
        msg.contains("schema_file") && msg.contains("read-only"),
        "{msg}"
    );
    Ok(())
}

#[tokio::test]
async fn load_schema_refuses_an_unknown_top_level_key() -> Result<()> {
    let files = tempfile::tempdir()?;
    let mut json = person_schema_json().await?;
    json.as_object_mut()
        .expect("a schema is a JSON object")
        .insert("lables".into(), serde_json::json!({}));
    let path = write_json(files.path(), &json)?;

    let db = Uni::in_memory().build().await?;
    let err = db
        .load_schema(&path)
        .await
        .expect_err("a misspelled schema key must be refused");
    assert!(text(&err).contains("lables"), "{}", text(&err));
    assert!(
        !db.schema_manager().schema().labels.contains_key("Person"),
        "a refused file must change nothing"
    );
    Ok(())
}

#[tokio::test]
async fn load_schema_refuses_an_unknown_nested_key() -> Result<()> {
    let files = tempfile::tempdir()?;
    let mut json = person_schema_json().await?;
    json["properties"]["Person"]["name"]
        .as_object_mut()
        .expect("a property is a JSON object")
        .insert("nulable".into(), serde_json::json!(true));
    let path = write_json(files.path(), &json)?;

    let db = Uni::in_memory().build().await?;
    let err = db
        .load_schema(&path)
        .await
        .expect_err("a misspelled property key must be refused");
    let msg = text(&err);
    assert!(msg.contains("nulable"), "{msg}");
    assert!(msg.contains("properties.Person.name"), "{msg}");
    Ok(())
}

#[tokio::test]
async fn load_schema_reads_a_valid_file() -> Result<()> {
    let files = tempfile::tempdir()?;
    let path = write_json(files.path(), &person_schema_json().await?)?;
    let db = Uni::in_memory().build().await?;
    db.load_schema(&path).await?;
    assert!(db.schema_manager().schema().labels.contains_key("Person"));
    Ok(())
}
