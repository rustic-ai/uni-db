// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Where a nested branch looks for the indexes it inherited.
//!
//! Releases before 5.0.0 recorded the immediate parent as the place of every
//! inherited index, though its files stay where it was built. On a fork of a
//! fork, text and vector search then failed. These tests commit that fault and
//! check that `repair_inherited_indexes` corrects it.

// Rust guideline compliant

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{
    Array, FixedSizeListArray, RecordBatch, RecordBatchIterator, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use lance::Dataset;
use lance::dataset::transaction::{Operation, TransactionBuilder};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::table::format::IndexMetadata;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_linalg::distance::MetricType;
use tempfile::TempDir;
use uni_common::core::fork::ForkState;
use uni_common::core::schema::TokenizerConfig;
use uni_store::backend::lance_branch::{self, LanceBranching};
use uni_store::backend::{
    DistanceMetric, FilterExpr, ForkBranching, IndexBaseRepair, VectorQueryOpts, fts_analyzer,
};

const TABLE: &str = "t";
const ROWS: u64 = 32;

fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new(
            "emb",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]))
}

fn rows(ids: std::ops::Range<u64>) -> RecordBatch {
    let texts = ids.clone().map(|id| format!("common word{id}"));
    let vectors = ids.clone().map(|id| Some(vec![Some(id as f32), Some(0.0)]));
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(UInt64Array::from_iter_values(ids.clone())),
            Arc::new(StringArray::from_iter_values(texts)),
            Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(vectors, 2)),
        ],
    )
    .unwrap()
}

/// A table on main with an index of each kind, `a` cut from main, `b` from
/// `a` and `c` from `b`.
struct Line {
    dir: TempDir,
    branching: LanceBranching,
}

impl Line {
    async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let branching = LanceBranching::new(dir.path().display().to_string());
        let line = Self { dir, branching };
        let reader = RecordBatchIterator::new(vec![Ok(rows(0..ROWS))], schema());
        let mut main = Dataset::write(reader, &line.uri(), None).await.unwrap();
        main.create_index(
            &["id"],
            IndexType::Scalar,
            Some("by_id".into()),
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .unwrap();
        main.create_index(
            &["body"],
            IndexType::Inverted,
            Some("by_body".into()),
            &fts_analyzer::to_inverted_params(&TokenizerConfig::Standard, false).unwrap(),
            true,
        )
        .await
        .unwrap();
        main.create_index(
            &["emb"],
            IndexType::Vector,
            Some("by_emb".into()),
            &VectorIndexParams::ivf_flat(1, MetricType::L2),
            true,
        )
        .await
        .unwrap();
        let b = &line.branching;
        let version = b.current_version(TABLE).await.unwrap();
        b.create_branch(TABLE, "a", version).await.unwrap();
        for (child, parent) in [("b", "a"), ("c", "b")] {
            let version = b.current_version_on_branch(TABLE, parent).await.unwrap();
            b.create_branch_from(TABLE, child, parent, version)
                .await
                .unwrap();
        }
        line
    }

    fn uri(&self) -> String {
        format!("{}/{TABLE}.lance", self.dir.path().display())
    }

    async fn open(&self, branch: &str) -> Dataset {
        lance_branch::open_branch(&self.uri(), branch)
            .await
            .unwrap()
    }

    /// Each index of `branch` with the directory it is looked for in, by name.
    async fn places(&self, branch: &str) -> Vec<(String, String)> {
        let dataset = self.open(branch).await;
        let mut places: Vec<_> = dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .map(|index| {
                let base = index.base_id.expect("the index is inherited");
                let base = &dataset.manifest().base_paths[&base].path;
                (index.name.clone(), base.clone())
            })
            .collect();
        places.sort();
        places
    }

    /// Records `parent`'s directory as the place of every inherited index of
    /// `branch`, as releases before 5.0.0 did.
    async fn mislead(&self, branch: &str, parent: &str) {
        let dataset = self.open(branch).await;
        let suffix = format!("/tree/{parent}");
        let wrong = *dataset
            .manifest()
            .base_paths
            .iter()
            .find(|(_, base)| base.path.ends_with(&suffix))
            .expect("a branch names its parent")
            .0;
        let before = dataset.load_indices().await.unwrap();
        let after = before
            .iter()
            .map(|index| IndexMetadata {
                base_id: Some(wrong),
                ..index.clone()
            })
            .collect();
        let transaction = TransactionBuilder::new(
            dataset.version().version,
            Operation::CreateIndex {
                new_indices: after,
                removed_indices: before.to_vec(),
            },
        )
        .build();
        lance::dataset::CommitBuilder::new(Arc::new(dataset))
            .execute(transaction)
            .await
            .unwrap();
    }

    async fn repair(&self, branch: &str) -> IndexBaseRepair {
        let mut repair = self
            .branching
            .repair_inherited_indexes(TABLE, branch)
            .await
            .unwrap();
        repair.repaired.sort();
        repair.missing.sort();
        repair
    }

    async fn nearest(&self, branch: &str) -> anyhow::Result<Vec<u64>> {
        let found = self
            .branching
            .vector_search_on_branch(
                TABLE,
                branch,
                "emb",
                &[7.0, 0.0],
                1,
                DistanceMetric::L2,
                &FilterExpr::Literal(true),
                VectorQueryOpts::default(),
            )
            .await?;
        Ok(ids(&found))
    }

    async fn text(&self, branch: &str) -> anyhow::Result<Vec<u64>> {
        let found = self
            .branching
            .full_text_search_on_branch(
                TABLE,
                branch,
                "body",
                "word9",
                5,
                &FilterExpr::Literal(true),
            )
            .await?;
        Ok(ids(&found))
    }

    /// The folders with the index files of main.
    fn index_folders(&self) -> Vec<PathBuf> {
        let indices = Path::new(&self.uri()).join("_indices");
        std::fs::read_dir(indices)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }
}

fn ids(batches: &[RecordBatch]) -> Vec<u64> {
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column_by_name("id").unwrap();
            let ids = ids.as_any().downcast_ref::<UInt64Array>().unwrap();
            ids.values().to_vec()
        })
        .collect()
}

fn all_kinds() -> Vec<String> {
    ["by_body", "by_emb", "by_id"].map(String::from).to_vec()
}

#[tokio::test]
async fn a_wrong_base_is_corrected_for_every_kind_and_level() {
    let line = Line::new().await;
    let main = line.uri();
    for (branch, parent) in [("b", "a"), ("c", "b")] {
        // As the library records it now: right.
        for (index, place) in line.places(branch).await {
            assert_eq!(place, main, "{index} of {branch}");
        }
        line.mislead(branch, parent).await;
        let wrong = format!("{main}/tree/{parent}");
        assert!(line.places(branch).await.iter().all(|(_, at)| *at == wrong));
        // The defect: neither search finds its index.
        assert!(line.nearest(branch).await.is_err());
        assert!(line.text(branch).await.is_err());
    }

    // The child is corrected on its own, whatever its parent records.
    for branch in ["c", "b"] {
        assert_eq!(
            line.repair(branch).await,
            IndexBaseRepair {
                repaired: all_kinds(),
                missing: Vec::new(),
            }
        );
        for (index, place) in line.places(branch).await {
            assert_eq!(place, main, "{index} of {branch}");
        }
        assert_eq!(line.nearest(branch).await.unwrap(), [7]);
        assert_eq!(line.text(branch).await.unwrap(), [9]);
        let rows = line.branching.row_count_on_branch(TABLE, branch).await;
        assert_eq!(rows.unwrap() as u64, ROWS);
    }
}

#[tokio::test]
async fn an_index_built_on_a_parent_fork_is_found_there() {
    let line = Line::new().await;
    let b = &line.branching;
    b.create_scalar_index_on_branch(TABLE, "a", "body", "of_a")
        .await
        .unwrap();
    for (child, parent) in [("d", "a"), ("e", "d")] {
        let version = b.current_version_on_branch(TABLE, parent).await.unwrap();
        b.create_branch_from(TABLE, child, parent, version)
            .await
            .unwrap();
    }
    line.mislead("e", "d").await;

    let mut expected = all_kinds();
    expected.push("of_a".to_string());
    assert_eq!(line.repair("e").await.repaired, expected);
    let main = line.uri();
    for (index, place) in line.places("e").await {
        let built = match index.as_str() {
            "of_a" => format!("{main}/tree/a"),
            _ => main.clone(),
        };
        assert_eq!(place, built, "{index}");
    }
}

#[tokio::test]
async fn nothing_to_correct_makes_no_commit() {
    let line = Line::new().await;
    line.mislead("b", "a").await;
    assert_eq!(line.repair("b").await.repaired, all_kinds());

    for branch in ["a", "b", "c"] {
        let before = line.branching.current_version_on_branch(TABLE, branch);
        let before = before.await.unwrap();
        assert_eq!(line.repair(branch).await, IndexBaseRepair::default());
        let after = line.branching.current_version_on_branch(TABLE, branch);
        assert_eq!(after.await.unwrap(), before, "{branch}");
    }
}

#[tokio::test]
async fn an_index_without_files_is_reported_not_moved() {
    let line = Line::new().await;
    line.mislead("b", "a").await;
    let folders = line.index_folders();
    assert_eq!(folders.len(), 3);
    for folder in folders {
        std::fs::remove_dir_all(folder).unwrap();
    }

    let before = line.branching.current_version_on_branch(TABLE, "b");
    let before = before.await.unwrap();
    assert_eq!(
        line.repair("b").await,
        IndexBaseRepair {
            repaired: Vec::new(),
            missing: all_kinds(),
        }
    );
    let after = line.branching.current_version_on_branch(TABLE, "b");
    assert_eq!(after.await.unwrap(), before);

    // The check says the same, and that no row is lost.
    let check = line.branching.inspect_branch(TABLE, "b").await.unwrap();
    assert_eq!(check.state, ForkState::Damaged);
    assert_eq!(check.missing_indexes, all_kinds());
    assert_eq!(check.missing_files(), 0);
    assert!(check.example.unwrap().contains("/_indices/"));

    // An emptied branch keeps the entries and needs none of them.
    line.branching
        .replace_branch_tip(TABLE, "b", vec![rows(100..102)], schema())
        .await
        .unwrap();
    assert!(!line.places("b").await.is_empty());
    let check = line.branching.inspect_branch(TABLE, "b").await.unwrap();
    assert_eq!(check.state, ForkState::Sound, "{check:?}");
    assert!(check.missing_indexes.is_empty());
    assert_eq!(line.repair("b").await, IndexBaseRepair::default());
}
