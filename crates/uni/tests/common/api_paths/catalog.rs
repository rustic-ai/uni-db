// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A catalog provider serving `CatLabel` with three rows (`id` 1, 2, 3).
//!
//! Catalog labels resolve through the plugin registry, so a planner built
//! without it (the K3 subquery planners) reads them as empty.

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;
use uni_db::Uni;
use uni_plugin::traits::catalog::{CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar};

#[derive(Debug)]
struct Table {
    schema: SchemaRef,
    batch: RecordBatch,
}

impl CatalogTable for Table {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::iter(vec![Ok(self.batch.clone())]),
        )))
    }
}

#[derive(Debug)]
struct Catalog {
    table: Arc<Table>,
}

impl CatalogProvider for Catalog {
    fn name(&self) -> &str {
        "api_paths"
    }

    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: "CatLabel".into(),
            doc: String::new(),
        }])
    }

    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![])
    }

    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        (label == "CatLabel").then(|| Arc::clone(&self.table) as Arc<dyn CatalogTable>)
    }

    fn resolve_edge_type(&self, _edge: &str) -> Option<Arc<dyn CatalogTable>> {
        None
    }
}

/// Register the `CatLabel` catalog on `db`.
///
/// # Errors
///
/// A registration the plugin registry refuses.
pub fn register(db: &Uni) -> anyhow::Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        ArrowDataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )?;
    let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
    let mut r = PluginRegistrar::new(
        PluginId::new("api_paths_catalog"),
        &caps,
        db.plugin_registry(),
    );
    r.catalog(Arc::new(Catalog {
        table: Arc::new(Table { schema, batch }),
    }) as Arc<dyn CatalogProvider>)
        .map_err(|e| anyhow::anyhow!("catalog registration: {e:?}"))?;
    r.commit_to_registry()
        .map_err(|e| anyhow::anyhow!("catalog commit: {e:?}"))?;
    Ok(())
}
