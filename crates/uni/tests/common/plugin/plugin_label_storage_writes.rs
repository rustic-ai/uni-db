// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Writes to a label served by plugin label storage are refused.
//!
//! Reads of such a label come from the plugin's `Storage::read_batch`, so a
//! row written to native storage was visible only until the next flush and
//! then vanished (observed: rows `["written", "plugin-row"]` before the flush,
//! `["plugin-row"]` after, with the commit reporting success).

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use uni_db::{DataType as UDt, Uni, UniError};
use uni_plugin::traits::storage::{Storage, WriteHandle};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar};

struct OneRow {
    schema: SchemaRef,
}

impl std::fmt::Debug for OneRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OneRow")
    }
}

#[async_trait]
impl Storage for OneRow {
    async fn read_batch(
        &self,
        _table: &str,
        _predicate: Option<&Expr>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(UInt64Array::from(vec![1u64])),
                Arc::new(BooleanArray::from(vec![false])),
                Arc::new(UInt64Array::from(vec![1u64])),
                Arc::new(StringArray::from(vec![Some("plugin-row")])),
            ],
        )
        .map_err(|e| FnError::new(0x100, e.to_string()))?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(vec![Ok(batch)]),
        )))
    }
    async fn write_batch(&self, _t: &str, _b: &RecordBatch) -> Result<WriteHandle, FnError> {
        Err(FnError::new(0x100, "read-only"))
    }
    async fn list_tables(&self) -> Result<Vec<String>, FnError> {
        Ok(vec!["Person".to_owned()])
    }
    async fn delete(&self, _t: &str, _p: &Expr) -> Result<u64, FnError> {
        Err(FnError::new(0x100, "read-only"))
    }
}

async fn db_with_plugin_person() -> anyhow::Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Person")
        .property("name", UDt::String)
        .apply()
        .await?;
    db.schema()
        .label("Native")
        .property("name", UDt::String)
        .apply()
        .await?;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("_vid", DataType::UInt64, false),
        Field::new("_deleted", DataType::Boolean, false),
        Field::new("_version", DataType::UInt64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let caps = CapabilitySet::from_iter_of([Capability::Storage]);
    let mut r = PluginRegistrar::new(PluginId::new("lswrite"), &caps, db.plugin_registry());
    r.label_storage("Person", Arc::new(OneRow { schema }) as Arc<dyn Storage>)?;
    r.commit_to_registry()?;
    Ok(db)
}

fn assert_refused(err: &UniError) {
    match err {
        UniError::InvalidArgument { message, .. } => {
            assert!(message.contains("'Person'"), "names the label: {message}");
            assert!(
                message.contains("plugin label storage"),
                "says why: {message}"
            );
        }
        other => panic!("expected InvalidArgument naming the label, got {other:?}"),
    }
}

async fn names(db: &Uni) -> anyhow::Result<Vec<String>> {
    Ok(db
        .session()
        .query("MATCH (n:Person) RETURN n.name AS n")
        .await?
        .rows()
        .iter()
        .filter_map(|r| r.get::<String>("n").ok())
        .collect())
}

#[tokio::test]
async fn create_on_plugin_storage_label_is_refused() -> anyhow::Result<()> {
    let db = db_with_plugin_person().await?;
    let s = db.session();
    let tx = s.tx().await?;
    let err = tx
        .execute("CREATE (:Person {name: 'written'})")
        .await
        .expect_err("a write to a plugin-served label must be refused");
    assert_refused(&err);
    tx.rollback();
    db.flush().await?;
    assert_eq!(names(&db).await?, vec!["plugin-row".to_owned()]);

    // Other labels are unaffected.
    let tx = s.tx().await?;
    tx.execute("CREATE (:Native {name: 'ok'})").await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn set_and_delete_on_plugin_storage_rows_are_refused() -> anyhow::Result<()> {
    let db = db_with_plugin_person().await?;
    let s = db.session();
    for stmt in [
        "MATCH (n:Person) SET n.name = 'changed'",
        "MATCH (n:Person) DETACH DELETE n",
        "MERGE (:Person {name: 'merged'})",
    ] {
        let tx = s.tx().await?;
        let err = tx.execute(stmt).await.expect_err(stmt);
        assert_refused(&err);
        tx.rollback();
    }
    assert_eq!(names(&db).await?, vec!["plugin-row".to_owned()]);
    Ok(())
}

#[tokio::test]
async fn bulk_insert_on_plugin_storage_label_is_refused() -> anyhow::Result<()> {
    let db = db_with_plugin_person().await?;
    let tx = db.session().tx().await?;
    let mut writer = tx.bulk_writer().build()?;
    let row = std::collections::HashMap::from([(
        "name".to_owned(),
        uni_db::Value::String("bulk".to_owned()),
    )]);
    let err = writer
        .insert_vertices("Person", vec![row])
        .await
        .expect_err("a bulk insert into a plugin-served label must be refused");
    assert_refused(err.downcast_ref::<UniError>().expect("a typed UniError"));
    Ok(())
}
