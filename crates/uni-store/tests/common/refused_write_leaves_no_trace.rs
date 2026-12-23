// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A write the writer refuses leaves the main buffer as it was.
//!
//! These drive the writer without a transaction: a transaction that saw the
//! refusal is discarded, but the main buffer keeps, and later flushes, whatever
//! a refused write left in it.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use tempfile::TempDir;
use uni_common::Value;
use uni_common::config::UniConfig;
use uni_common::core::id::Vid;
use uni_common::core::schema::{
    Constraint, ConstraintTarget, ConstraintType, DataType, SchemaManager,
};
use uni_store::runtime::writer::Writer;
use uni_store::storage::manager::StorageManager;

struct Fixture {
    writer: Writer,
    knows: u32,
    _dir: TempDir,
}

/// `Person {name}` and `KNOWS {id}` with `KNOWS.id` UNIQUE.
async fn fixture(strict_schema: bool) -> Result<Fixture> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let schema = Arc::new(
        SchemaManager::load_from_store(store, &ObjectStorePath::from("schema.json")).await?,
    );
    schema.add_label("Person")?;
    schema.add_property("Person", "name", DataType::String, true)?;
    let person = || vec!["Person".to_string()];
    let knows = schema.add_edge_type("KNOWS", person(), person())?;
    schema.add_property("KNOWS", "id", DataType::String, true)?;
    schema.add_constraint(Constraint {
        name: "knows_id".to_string(),
        constraint_type: ConstraintType::Unique {
            properties: vec!["id".to_string()],
        },
        target: ConstraintTarget::EdgeType("KNOWS".to_string()),
        enabled: true,
    })?;
    schema.save().await?;
    let config = UniConfig {
        strict_schema,
        ..UniConfig::default()
    };
    let path = dir.path().to_str().expect("utf-8 path");
    let storage = Arc::new(StorageManager::new(path, schema.clone()).await?);
    let writer = Writer::new_with_config(storage, schema, 1, config, None, None, None).await?;
    Ok(Fixture {
        writer,
        knows,
        _dir: dir,
    })
}

/// `(vertices, edges, mutations)` in the main buffer.
fn buffered(writer: &Writer) -> (usize, usize, usize) {
    let l0 = writer.l0_manager.get_current();
    let l0 = l0.read();
    (
        l0.vertex_versions.len(),
        l0.edge_versions.len(),
        l0.mutation_count,
    )
}

/// Under `strict_schema` an undeclared label or edge type is refused before
/// the row reaches the buffer, one row at a time or in a batch.
#[tokio::test]
async fn strict_schema_refuses_before_buffering() -> Result<()> {
    let Fixture { writer, .. } = &fixture(true).await?;
    let person = ["Person".to_string()];
    let (a, b) = (writer.next_vid().await?, writer.next_vid().await?);
    for vid in [a, b] {
        writer
            .insert_vertex_with_labels(vid, HashMap::new(), &person, None)
            .await?;
    }
    let before = buffered(writer);
    let mut wrong = Vec::new();
    let undeclared = vec!["Person".to_string(), "Ghost".to_string()];

    let vid = writer.next_vid().await?;
    let single = writer
        .insert_vertex_with_labels(vid, HashMap::new(), &undeclared, None)
        .await
        .map(|_| ());
    let after_single = buffered(writer);

    let vids = writer.allocate_vids(2).await?;
    let batch = writer
        .insert_vertices_batch(vids, vec![HashMap::new(); 2], undeclared, None)
        .await
        .map(|_| ());
    let after_batch = buffered(writer);

    let eid = writer.next_eid(77).await?;
    let edge = writer
        .insert_edge(a, b, 77, eid, HashMap::new(), Some("GHOST".into()), None)
        .await;
    for (what, result, after) in [
        ("vertex", single, after_single),
        ("batch", batch, after_batch),
        ("edge", edge, buffered(writer)),
    ] {
        let refused = result
            .as_ref()
            .is_err_and(|e| e.to_string().contains("strict_schema"));
        if !refused || after != before {
            wrong.push(format!(
                "{what}: {result:?}, buffer {before:?} -> {after:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An edge the buffer refuses (its endpoint was deleted) does not hold its
/// UNIQUE key: the same key on a valid edge is accepted.
#[tokio::test]
async fn a_refused_edge_does_not_hold_its_unique_key() -> Result<()> {
    let Fixture { writer, knows, .. } = &fixture(false).await?;
    let person = ["Person".to_string()];
    let mut vids: Vec<Vid> = Vec::new();
    for _ in 0..3 {
        let vid = writer.next_vid().await?;
        writer
            .insert_vertex_with_labels(vid, HashMap::new(), &person, None)
            .await?;
        vids.push(vid);
    }
    writer
        .delete_vertex(vids[2], Some(person.to_vec()), None)
        .await?;
    let props = || HashMap::from([("id".to_string(), Value::String("k".into()))]);
    let edge = async |dst: Vid| {
        let eid = writer.next_eid(*knows).await?;
        writer
            .insert_edge(
                vids[0],
                dst,
                *knows,
                eid,
                props(),
                Some("KNOWS".into()),
                None,
            )
            .await
    };
    edge(vids[2])
        .await
        .expect_err("precondition: the endpoint is deleted");
    edge(vids[1])
        .await
        .expect("the refused edge must not hold the key");
    Ok(())
}
