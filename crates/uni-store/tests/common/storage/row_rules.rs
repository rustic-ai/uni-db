// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Row rules every reader and writer of a table shares: a tombstone wins a
//! tie of versions, and a delete names the rows it removes.

// Rust guideline compliant

use std::collections::HashMap;

use uni_common::Value;
use uni_common::core::id::{Eid, Vid};
use uni_store::backend::lance::LanceDbBackend;
use uni_store::backend::traits::StorageBackend;
use uni_store::backend::types::FilterExpr;
use uni_store::storage::main_edge::MainEdgeDataset;
use uni_store::storage::main_vertex::MainVertexDataset;

/// With a live and a deleted row at one version the tombstone wins, whatever
/// the row order, in every reader.
#[tokio::test]
async fn a_tie_of_versions_goes_to_the_tombstone() {
    let mut wrong = Vec::new();
    for dead_last in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let be = LanceDbBackend::connect(dir.path().to_str().unwrap(), None)
            .await
            .unwrap();
        let backend: &dyn StorageBackend = &be;
        let props = HashMap::from([("k".to_string(), Value::Int(1))]);
        let (vid, eid) = (Vid::new(1), Eid::new(7));
        for dead in [!dead_last, dead_last] {
            let v = MainVertexDataset::build_record_batch(
                &[(vid, vec!["N".to_string()], props.clone(), dead, 5)],
                None,
                None,
            )
            .unwrap();
            MainVertexDataset::write_batch(backend, v).await.unwrap();
            let e = MainEdgeDataset::build_record_batch(
                &[(eid, vid, vid, "E".to_string(), props.clone(), dead, 5)],
                None,
                None,
            )
            .unwrap();
            MainEdgeDataset::write_batch(backend, e).await.unwrap();
        }
        let live = [
            (
                "edge find_props_by_eid",
                MainEdgeDataset::find_props_by_eid(backend, eid, None)
                    .await
                    .unwrap()
                    .is_some(),
            ),
            (
                "edge find_props_by_eids",
                MainEdgeDataset::find_props_by_eids(backend, &[eid], None)
                    .await
                    .unwrap()
                    .contains_key(&eid),
            ),
            (
                "edge find_edges_by_type_names",
                !MainEdgeDataset::find_edges_by_type_names(backend, &["E"], None)
                    .await
                    .unwrap()
                    .is_empty(),
            ),
            (
                "vertex find_props_by_vid",
                MainVertexDataset::find_props_by_vid(backend, vid, None)
                    .await
                    .unwrap()
                    .is_some(),
            ),
            (
                "vertex find_labels_by_vid",
                MainVertexDataset::find_labels_by_vid(backend, vid, None)
                    .await
                    .unwrap()
                    .is_some(),
            ),
            (
                "vertex find_batch_props_by_vids",
                MainVertexDataset::find_batch_props_by_vids(backend, &[vid], None)
                    .await
                    .unwrap()
                    .contains_key(&vid),
            ),
            (
                "vertex find_batch_labels_by_vids",
                MainVertexDataset::find_batch_labels_by_vids(backend, &[vid], None)
                    .await
                    .unwrap()
                    .contains_key(&vid),
            ),
        ];
        for (reader, alive) in live {
            if alive {
                wrong.push(format!("{reader} (tombstone last: {dead_last}): alive"));
            }
        }
    }
    assert!(wrong.is_empty(), "want deleted\n{}", wrong.join("\n"));
}

/// A filter that matches everything does not empty a table, as on a branch.
#[tokio::test]
async fn a_delete_without_a_condition_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let be = LanceDbBackend::connect(dir.path().to_str().unwrap(), None)
        .await
        .unwrap();
    let batch = MainVertexDataset::build_record_batch(
        &[(Vid::new(1), vec!["N".to_string()], HashMap::new(), false, 1)],
        None,
        None,
    )
    .unwrap();
    MainVertexDataset::write_batch(&be, batch).await.unwrap();
    let table = MainVertexDataset::table_name();
    let result = be.delete_rows(table, &FilterExpr::default()).await;
    let left = be.count_rows(table, None).await.unwrap();
    assert!(
        result.is_err() && left == 1,
        "delete returned {result:?}, {left} rows left"
    );
}

/// A vertex that takes over the `ext_id` of one deleted in the same commit is
/// found, whatever the row order; a deleted one is not.
#[tokio::test]
async fn an_ext_id_reused_at_one_version_finds_the_live_vertex() {
    let (old, new) = (Vid::new(1), Vid::new(2));
    let props = HashMap::from([("ext_id".to_string(), Value::String("x".into()))]);
    let row = |vid, dead| (vid, vec!["N".to_string()], props.clone(), dead, 5);
    let cases = [
        (
            "taken over",
            vec![row(old, true), row(new, false)],
            Some(new),
        ),
        (
            "taken over",
            vec![row(new, false), row(old, true)],
            Some(new),
        ),
        ("deleted", vec![row(old, true), row(old, false)], None),
        ("deleted", vec![row(old, false), row(old, true)], None),
    ];
    for (i, (what, rows, want)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let be = LanceDbBackend::connect(dir.path().to_str().unwrap(), None)
            .await
            .unwrap();
        for row in rows {
            let batch = MainVertexDataset::build_record_batch(&[row], None, None).unwrap();
            MainVertexDataset::write_batch(&be, batch).await.unwrap();
        }
        let one = MainVertexDataset::find_by_ext_id(&be, "x", None)
            .await
            .unwrap();
        assert_eq!(one, want, "case {i}, {what}");
        let many = MainVertexDataset::find_by_ext_ids_counted(&be, &["x".to_string()], None, None)
            .await
            .unwrap();
        assert_eq!(many.get("x").copied(), want, "case {i}, {what}, batched");
    }
}
