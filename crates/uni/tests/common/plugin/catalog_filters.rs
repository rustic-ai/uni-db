// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Conditions on nodes and relationships that a plugin's tables serve.
//!
//! The position of a row in a table's scan is part of the id of its node or
//! relationship. A table may leave out rows that a filter handed to it excludes,
//! and the rows after them would then have other ids than in the reads of
//! relationship ends. So the engine evaluates every condition itself. The tables
//! here do leave rows out as soon as they are handed anything.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use arrow_array::{Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;
use uni_db::Uni;
use uni_plugin::traits::catalog::{CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar};

/// The scans of a statement that were handed a filter or a limit.
type Told = Arc<AtomicUsize>;

/// A table that gives its last row only when it is handed a filter, and no more
/// rows than a limit it is handed.
struct Obliging {
    rows: Mutex<RecordBatch>,
    told: Told,
}

impl Obliging {
    fn new(rows: RecordBatch, told: &Told) -> Arc<Self> {
        Arc::new(Self {
            rows: Mutex::new(rows),
            told: Arc::clone(told),
        })
    }
}

impl CatalogTable for Obliging {
    fn schema(&self) -> SchemaRef {
        self.rows.lock().expect("rows").schema()
    }

    fn scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        let mut rows = self.rows.lock().expect("rows").clone();
        if !filters.is_empty() || limit.is_some() {
            self.told.fetch_add(1, Ordering::SeqCst);
        }
        if !filters.is_empty() {
            rows = rows.slice(rows.num_rows() - 1, 1);
        }
        if let Some(limit) = limit {
            rows = rows.slice(0, limit.min(rows.num_rows()));
        }
        if let Some(columns) = projection {
            rows = rows
                .project(columns)
                .map_err(|e| FnError::new(0x700, e.to_string()))?;
        }
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            rows.schema(),
            stream::iter([Ok(rows)]),
        )))
    }
}

/// Serves the label `Planet` and the relationship type `NEXT`.
struct Sky {
    planets: Arc<Obliging>,
    next: Arc<Obliging>,
}

impl CatalogProvider for Sky {
    fn name(&self) -> &str {
        "sky"
    }

    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: "Planet".into(),
            doc: String::new(),
        }])
    }

    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![CatalogEdgeType {
            name: "NEXT".into(),
            doc: String::new(),
        }])
    }

    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        (label == "Planet").then(|| Arc::clone(&self.planets) as Arc<dyn CatalogTable>)
    }

    fn resolve_edge_type(&self, edge: &str) -> Option<Arc<dyn CatalogTable>> {
        (edge == "NEXT").then(|| Arc::clone(&self.next) as Arc<dyn CatalogTable>)
    }
}

/// The relationships from each node of `ids` to the next, of length 1, 2, ..
fn chain(ids: &[u64]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("src_id", DataType::UInt64, false),
        Field::new("dst_id", DataType::UInt64, false),
        Field::new("length", DataType::Int64, true),
    ]);
    let ends = ids.get(1..).unwrap_or_default();
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(UInt64Array::from(ids[..ends.len()].to_vec())),
            Arc::new(UInt64Array::from(ends.to_vec())),
            Arc::new(Int64Array::from_iter_values(1..=ends.len() as i64)),
        ],
    )?)
}

/// The four planets `mercury`, `venus`, `earth` and `mars`, at the places 1 to
/// 4, each with a `NEXT` to the one after it; also returns the scans that were
/// told of a condition.
async fn sky() -> Result<(Uni, Told)> {
    let told = Told::default();
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("place", DataType::Int64, true),
    ]);
    let planets = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(vec!["mercury", "venus", "earth", "mars"])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        ],
    )?;
    let catalog = Arc::new(Sky {
        planets: Obliging::new(planets, &told),
        next: Obliging::new(chain(&[])?, &told),
    });

    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
    let mut registrar = PluginRegistrar::new(PluginId::new("sky"), &caps, db.plugin_registry());
    registrar.catalog(Arc::clone(&catalog) as Arc<dyn CatalogProvider>)?;
    registrar.commit_to_registry()?;

    let read = db
        .session()
        .query("MATCH (p:Planet) RETURN id(p) AS id ORDER BY p.place")
        .await?;
    // An id is negative as an integer when it has the highest bit.
    let ids: Vec<u64> = read
        .rows()
        .iter()
        .map(|row| row.get::<i64>("id").map(i64::cast_unsigned))
        .collect::<Result<_, _>>()?;
    assert_eq!(ids.len(), 4);
    *catalog.next.rows.lock().expect("rows") = chain(&ids)?;
    Ok((db, told))
}

/// The names in the column `name` of the answer to `query`, sorted.
async fn names(db: &Uni, query: &str) -> Result<Vec<String>> {
    let read = db.session().query(query).await?;
    let mut names: Vec<String> = read
        .rows()
        .iter()
        .map(|row| row.get::<String>("name"))
        .collect::<Result<_, _>>()?;
    names.sort();
    Ok(names)
}

#[tokio::test]
async fn a_condition_does_not_change_the_id_of_a_node() -> Result<()> {
    let (db, told) = sky().await?;
    let mut ids: BTreeMap<String, i64> = BTreeMap::new();
    for row in db
        .session()
        .query("MATCH (p:Planet) RETURN p.name AS name, id(p) AS id")
        .await?
        .rows()
    {
        ids.insert(row.get("name")?, row.get("id")?);
    }

    for pattern in [
        "MATCH (p:Planet) WHERE p.place = 4",
        "MATCH (p:Planet {place: 4})",
        "MATCH (p:Planet {name: 'mars'}) WHERE p.place > 1",
        "MATCH (p:Planet) WHERE p.place > 2",
        "MATCH (p:Planet) WHERE p.name STARTS WITH 'm'",
        "OPTIONAL MATCH (p:Planet) WHERE p.place = 3",
        "UNWIND [2, 4] AS place MATCH (p:Planet {place: place})",
    ] {
        let query = format!("{pattern} RETURN p.name AS name, id(p) AS id");
        let read = db.session().query(&query).await?;
        assert!(!read.is_empty(), "{query}");
        for row in read.rows() {
            let (name, id): (String, i64) = (row.get("name")?, row.get("id")?);
            assert_eq!(ids.get(&name), Some(&id), "{query}: {name}");
        }
    }
    assert_eq!(told.load(Ordering::SeqCst), 0, "a table was told");
    Ok(())
}

#[tokio::test]
async fn a_condition_meets_the_right_relationships() -> Result<()> {
    let (db, told) = sky().await?;
    let mut wrong = Vec::new();
    for (pattern, of, want) in [
        // On the start, on the end, on the relationship, and on all.
        (
            "(a:Planet {name: 'earth'})-[r:NEXT]->(b:Planet)",
            "b",
            "mars",
        ),
        (
            "(a:Planet)-[r:NEXT]->(b:Planet {name: 'venus'})",
            "a",
            "mercury",
        ),
        ("(a:Planet)-[r:NEXT {length: 2}]->(b:Planet)", "b", "earth"),
        (
            "(a:Planet {place: 3})-[r:NEXT {length: 3}]->(b:Planet {place: 4})",
            "b",
            "mars",
        ),
        ("(b:Planet {place: 4})<-[r:NEXT]-(a:Planet)", "a", "earth"),
        // Two steps.
        (
            "(a:Planet {place: 2})-[:NEXT]->(:Planet)-[:NEXT]->(b:Planet)",
            "b",
            "mars",
        ),
    ] {
        let query = format!("MATCH {pattern} RETURN {of}.name AS name");
        let got = names(&db, &query).await?;
        if got != [want] {
            wrong.push(format!("{query}: {got:?} instead of {want}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(told.load(Ordering::SeqCst), 0, "a table was told");
    Ok(())
}

/// A limit is applied to the filtered rows, not to those of the table.
#[tokio::test]
async fn a_limit_counts_the_rows_that_match() -> Result<()> {
    let (db, told) = sky().await?;
    let query = "MATCH (p:Planet) WHERE p.place > 2 RETURN p.name AS name ORDER BY p.place LIMIT 1";
    assert_eq!(names(&db, query).await?, ["earth"]);
    let query = "MATCH (p:Planet) WHERE p.place > 3 RETURN p.name AS name LIMIT 1";
    assert_eq!(names(&db, query).await?, ["mars"]);
    assert_eq!(told.load(Ordering::SeqCst), 0, "a table was told");
    Ok(())
}
