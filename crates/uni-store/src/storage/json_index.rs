// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::backend::table_names::StoredNames;
use crate::backend::types::{FilterExpr, Scalar};
use crate::storage::read_cut::ReadCut;
use anyhow::{Result, anyhow};
use arrow_array::builder::{ListBuilder, StringBuilder, UInt64Builder};
use arrow_array::{Array, ListArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::dataset::{Dataset, WriteMode};
use std::sync::Arc;
use uni_common::core::id::Vid;

pub struct JsonPathIndex {
    label: String,
    /// The path in letters, digits and `_`.
    path: String,
    uri: String,
    /// The store's read cut: lookups read the version it publishes, writes
    /// record theirs (an unrecorded dataset under `indexes/` is deleted by
    /// a writable open's reconciliation).
    cut: crate::storage::index_datasets::DatasetCut,
}

impl JsonPathIndex {
    pub fn new(base_uri: &str, label: &str, path: &str) -> Self {
        // Path might contain special chars like $.title -> idx_label_title
        let safe_path = path.replace(|c: char| !c.is_alphanumeric(), "_");
        Self {
            label: label.to_owned(),
            uri: Self::uri(base_uri, label, &safe_path, &StoredNames::default()),
            path: safe_path,
            cut: crate::storage::index_datasets::DatasetCut::none(),
        }
    }

    fn uri(base_uri: &str, label: &str, path: &str, names: &StoredNames) -> String {
        let path = names.json_index(label, path);
        format!("{base_uri}/{}", crate::location::uri_path(base_uri, &path))
    }

    /// The index under `base_uri`'s read cut `cut`.
    #[must_use]
    pub fn with_read_cut(mut self, base_uri: &str, cut: Arc<ReadCut>) -> Self {
        let names = ReadCut::stored_names(Some(&cut));
        self.uri = Self::uri(base_uri, &self.label, &self.path, &names);
        self.cut =
            crate::storage::index_datasets::DatasetCut::new(Some(cut), base_uri, &self.uri, true);
        self
    }

    pub async fn open(&self) -> Result<Arc<Dataset>> {
        let ds = self.cut.open(&self.uri).await?;
        Ok(Arc::new(ds))
    }

    pub fn get_arrow_schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![
            Field::new("value", ArrowDataType::Utf8, false),
            Field::new(
                "vids",
                ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::UInt64, true))),
                false,
            ),
        ]))
    }

    pub async fn write_entries(&self, entries: Vec<(String, Vec<Vid>)>) -> Result<()> {
        let schema = Self::get_arrow_schema();

        let mut value_builder = StringBuilder::new();
        let mut vids_builder = ListBuilder::new(UInt64Builder::new());

        for (val, vids) in entries {
            value_builder.append_value(val);
            for vid in vids {
                vids_builder.values().append_value(vid.as_u64());
            }
            vids_builder.append(true);
        }

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(value_builder.finish()),
                Arc::new(vids_builder.finish()),
            ],
        )?;

        // Retried: a losing Lance commit is retryable.
        crate::storage::manager::write_dataset_with_lance_conflict_retry(
            &self.uri,
            schema,
            vec![batch],
            WriteMode::Append,
            &self.cut.for_writes(),
        )
        .await?;
        Ok(())
    }

    pub async fn get_vids(&self, value: &str) -> Result<Vec<Vid>> {
        // An absent dataset is an empty index; anything else is a failure and
        // must not read as "no matches" (#233).
        let ds = match self.open().await {
            Ok(ds) => ds,
            Err(e) if crate::store_utils::is_dataset_not_found(&e) => return Ok(vec![]),
            Err(e) => return Err(e),
        };

        // Scan and filter (MVP). Quoting and escaping are `FilterExpr::to_sql`'s
        // job — a value containing `'` would otherwise close the literal early
        // and produce a malformed predicate.
        let predicate = FilterExpr::equals("value", Scalar::Str(value.to_string())).to_sql()?;
        let mut stream = ds.scan().filter(&predicate)?.try_into_stream().await?;

        let mut result = Vec::new();

        while let Some(batch) = stream.try_next().await? {
            let vids_col = batch
                .column_by_name("vids")
                .ok_or(anyhow!("Missing vids column"))?
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or(anyhow!("Invalid vids column type"))?;

            for i in 0..batch.num_rows() {
                let list = vids_col.value(i);
                let uint64_list = list
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or(anyhow!("Invalid inner type"))?;

                for j in 0..uint64_list.len() {
                    result.push(Vid::from(uint64_list.value(j)));
                }
            }
        }
        Ok(result)
    }
}
