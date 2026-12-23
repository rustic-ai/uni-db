// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every newest-first question asked of the unflushed buffers is answered by the
//! newest buffer that knows: the transaction's, the current, then the pending
//! ones from the newest to the oldest.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use object_store::ObjectStore;
use uni_common::Value;
use uni_common::core::id::Vid;
use uni_common::core::schema::DataType;

/// A writer over labels `Old` and `New` and edge types `FromOld`, `FromNew`.
async fn layered_writer() -> (
    tempfile::TempDir,
    uni_store::runtime::writer::Writer,
    [u32; 2],
) {
    use uni_common::core::schema::SchemaManager;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let schema = Arc::new(
        SchemaManager::load_from_store(store, &object_store::path::Path::from("schema.json"))
            .await
            .unwrap(),
    );
    for label in ["Old", "New"] {
        schema.add_label(label).unwrap();
        schema
            .add_property(label, "k", DataType::Int64, true)
            .unwrap();
    }
    let any = || vec!["Old".to_string(), "New".to_string()];
    let types = [
        schema
            .add_edge_type("FromOld", vec!["Old".into()], any())
            .unwrap(),
        schema
            .add_edge_type("FromNew", vec!["New".into()], any())
            .unwrap(),
    ];
    schema.save().await.unwrap();
    let storage = Arc::new(
        uni_store::storage::manager::StorageManager::new(&uri, schema.clone())
            .await
            .unwrap(),
    );
    let writer = uni_store::runtime::writer::Writer::new(storage, schema, 1)
        .await
        .unwrap();
    (dir, writer, types)
}

/// Moves the current buffer to the pending-flush list without flushing it.
fn rotate(writer: &uni_store::runtime::writer::Writer) {
    let next = writer.l0_manager.get_current().read().current_version + 1;
    let _pending = writer.l0_manager.begin_flush(next, None);
}

/// A vertex created `Old` in the older pending buffer, relabeled `New` in the
/// newer one.
async fn relabeled_across_pending(writer: &uni_store::runtime::writer::Writer) -> Vid {
    let vid = writer.next_vid().await.unwrap();
    let props = HashMap::from([("k".to_string(), Value::Int(1))]);
    writer
        .insert_vertex_with_labels(vid, props, &["Old".to_string()], None)
        .await
        .unwrap();
    rotate(writer);
    writer
        .l0_manager
        .get_current()
        .write()
        .set_vertex_labels(vid, &["New".to_string()]);
    rotate(writer);
    assert_eq!(writer.l0_manager.get_pending_flush().len(), 2);
    vid
}

/// the newer pending buffer decides.
#[tokio::test]
async fn vertex_labels_come_from_the_newest_pending_buffer() {
    let (_dir, writer, _) = layered_writer().await;
    let vid = relabeled_across_pending(&writer).await;
    let got = writer.get_vertex_labels(vid, None).await.unwrap();
    assert_eq!(got, Some(vec!["New".to_string()]));
}

/// the transaction's own labels decide.
#[tokio::test]
async fn vertex_labels_come_from_the_transaction_first() {
    let (_dir, writer, _) = layered_writer().await;
    let vid = writer.next_vid().await.unwrap();
    writer
        .insert_vertex_with_labels(vid, HashMap::new(), &["Old".to_string()], None)
        .await
        .unwrap();
    let tx = writer.create_transaction_l0();
    tx.write().set_vertex_labels(vid, &["New".to_string()]);
    let got = writer.get_vertex_labels(vid, Some(&tx)).await.unwrap();
    assert_eq!(got, Some(vec!["New".to_string()]));
}

/// a vertex deleted in the current buffer has
/// no labels, whatever an older buffer says.
#[tokio::test]
async fn a_current_tombstone_hides_pending_labels() {
    let (_dir, writer, _) = layered_writer().await;
    let vid = writer.next_vid().await.unwrap();
    writer
        .insert_vertex_with_labels(vid, HashMap::new(), &["Old".to_string()], None)
        .await
        .unwrap();
    rotate(&writer);
    writer
        .delete_vertex(vid, Some(vec!["Old".to_string()]), None)
        .await
        .unwrap();
    assert_eq!(writer.get_vertex_labels(vid, None).await.unwrap(), None);
}

/// edge endpoints are checked against the
/// newest labels.
#[tokio::test]
async fn endpoint_checks_use_the_newest_labels() {
    let (_dir, writer, [from_old, from_new]) = layered_writer().await;
    let vid = relabeled_across_pending(&writer).await;
    let mut verdicts = Vec::new();
    for (name, id) in [("FromNew", from_new), ("FromOld", from_old)] {
        let eid = writer.next_eid(id).await.unwrap();
        let inserted = writer
            .insert_edge(
                vid,
                vid,
                id,
                eid,
                HashMap::new(),
                Some(name.to_string()),
                None,
            )
            .await;
        verdicts.push(inserted.is_ok());
    }
    assert_eq!(
        verdicts,
        [true, false],
        "[from :New accepted, from :Old accepted]"
    );
}

/// a delete tombstones the vertex under its
/// newest labels.
#[tokio::test]
async fn a_delete_uses_the_newest_labels() {
    let (_dir, writer, _) = layered_writer().await;
    // Two pending buffers.
    let vid = relabeled_across_pending(&writer).await;
    writer.delete_vertex(vid, None, None).await.unwrap();
    let pending = writer
        .l0_manager
        .get_current()
        .read()
        .vertex_labels
        .get(&vid)
        .cloned();
    // Labels in the current buffer, deleted from a transaction.
    let vid = writer.next_vid().await.unwrap();
    writer
        .insert_vertex_with_labels(vid, HashMap::new(), &["Old".to_string()], None)
        .await
        .unwrap();
    let tx = writer.create_transaction_l0();
    writer.delete_vertex(vid, None, Some(&tx)).await.unwrap();
    let current = tx.read().vertex_labels.get(&vid).cloned();
    assert_eq!(
        (pending, current),
        (Some(vec!["New".to_string()]), Some(vec!["Old".to_string()])),
        "(relabeled across pending buffers, created in the current buffer)"
    );
}
