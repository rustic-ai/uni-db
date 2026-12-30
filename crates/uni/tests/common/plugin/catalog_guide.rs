// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The provider of `website/docs/plugins/catalog-providers.md`, as the guide shows it.
//!
//! A change here is a change there.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use arrow_array::{Float64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use uni_db::Uni;
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::catalog::{CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, ProvidedSurfaces, Scope, SideEffects,
};

/// A table in memory whose rows can be replaced.
pub struct Table {
    rows: RwLock<RecordBatch>,
}

impl Table {
    fn new(fields: Vec<Field>) -> Arc<Self> {
        let schema = Arc::new(Schema::new(fields));
        Arc::new(Self {
            rows: RwLock::new(RecordBatch::new_empty(schema)),
        })
    }

    pub fn replace(&self, rows: RecordBatch) {
        *self.rows.write().expect("no writer panics") = rows;
    }
}

impl CatalogTable for Table {
    fn schema(&self) -> SchemaRef {
        self.rows.read().expect("no writer panics").schema()
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        // Every row, in the same order each time: the position is the id.
        let rows = self.rows.read().expect("no writer panics").clone();
        Ok(batch_into_stream(rows))
    }
}

/// Serves the label `Station` and the relationship type `NEAR`.
pub struct Weather {
    pub stations: Arc<Table>,
    pub near: Arc<Table>,
}

impl Weather {
    pub fn new() -> Self {
        Self {
            stations: Table::new(vec![
                Field::new("code", DataType::Utf8, false),
                Field::new("celsius", DataType::Float64, true),
            ]),
            near: Table::new(vec![
                Field::new("src_id", DataType::UInt64, false),
                Field::new("dst_id", DataType::UInt64, false),
                Field::new("km", DataType::Float64, true),
            ]),
        }
    }
}

impl CatalogProvider for Weather {
    fn name(&self) -> &str {
        "weather"
    }

    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: "Station".into(),
            doc: "A weather station.".to_owned(),
        }])
    }

    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![CatalogEdgeType {
            name: "NEAR".into(),
            doc: "From a city to a station.".to_owned(),
        }])
    }

    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        (label == "Station").then(|| Arc::clone(&self.stations) as Arc<dyn CatalogTable>)
    }

    fn resolve_edge_type(&self, name: &str) -> Option<Arc<dyn CatalogTable>> {
        (name == "NEAR").then(|| Arc::clone(&self.near) as Arc<dyn CatalogTable>)
    }
}

/// The plugin that registers the provider.
pub struct WeatherPlugin {
    manifest: PluginManifest,
    weather: Arc<Weather>,
}

impl WeatherPlugin {
    pub fn new(weather: Arc<Weather>) -> Result<Self, PluginError> {
        Ok(Self {
            manifest: PluginManifest {
                id: PluginId::new("ai.example.weather"),
                version: "0.1.0".parse().expect("a version"),
                abi: AbiRange::parse("^1")?,
                depends_on: vec![],
                capabilities: CapabilitySet::from_iter_of([Capability::Catalog]),
                determinism: Determinism::Pure,
                side_effects: SideEffects::ReadOnly,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides: ProvidedSurfaces::default(),
                docs: "Weather stations.".to_owned(),
                metadata: BTreeMap::new(),
            },
            weather,
        })
    }
}

impl Plugin for WeatherPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        r.catalog(Arc::clone(&self.weather) as Arc<dyn CatalogProvider>)?;
        Ok(())
    }
}

#[tokio::test]
async fn the_provider_of_the_guide_answers() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:City {name: 'Bergen'})").await?;
    tx.commit().await?;

    let weather = Arc::new(Weather::new());
    db.add_plugin(WeatherPlugin::new(Arc::clone(&weather))?)?;

    weather.stations.replace(RecordBatch::try_new(
        weather.stations.schema(),
        vec![
            Arc::new(StringArray::from(vec!["FLO", "OSL"])),
            Arc::new(Float64Array::from(vec![Some(7.5), None])),
        ],
    )?);

    // An id of a served node is negative as an `i64`: read it back as a `u64`.
    let bergen = session
        .query("MATCH (c:City {name: 'Bergen'}) RETURN id(c) AS id")
        .await?
        .rows()[0]
        .get::<i64>("id")? as u64;
    let station = session
        .query("MATCH (s:Station {code: 'FLO'}) RETURN id(s) AS id")
        .await?
        .rows()[0]
        .get::<i64>("id")? as u64;

    weather.near.replace(RecordBatch::try_new(
        weather.near.schema(),
        vec![
            Arc::new(UInt64Array::from(vec![bergen])),
            Arc::new(UInt64Array::from(vec![station])),
            Arc::new(Float64Array::from(vec![1.2])),
        ],
    )?);

    let rows = session
        .query(
            "MATCH (c:City)-[r:NEAR]->(s:Station) \
             RETURN c.name AS city, s.code AS station, r.km AS km",
        )
        .await?;
    let row = &rows.rows()[0];
    assert_eq!(rows.len(), 1);
    assert_eq!(row.get::<String>("city")?, "Bergen");
    assert_eq!(row.get::<String>("station")?, "FLO");
    assert_eq!(row.get::<f64>("km")?, 1.2);
    Ok(())
}
