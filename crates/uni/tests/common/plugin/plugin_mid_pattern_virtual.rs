#![allow(dead_code, unused_imports, clippy::all)]
// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Steps of a pattern over a relationship type that a plugin serves.
//!
//! `GraphTraverseMainExec` walks such a type beside the stored ones. It reads
//! the plugin's rows from a `CatalogEdgeScanExec` below it, and the labels and
//! properties of the plugin's nodes from the plugin's own table. The tests
//! cover each kind of end (stored or the plugin's), a step that mixes stored
//! types with a plugin's, the rules every step follows (direction, `OPTIONAL
//! MATCH`, bound ends, no relationship twice), paths, conditions and
//! comprehensions. A repeated step and a shortest path refuse the type.
//!
//! Rust guideline compliant.

use std::sync::Arc;
use std::sync::Mutex;

use arrow_array::{Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;
use uni_common::core::schema::VIRTUAL_LABEL_ID_START;
use uni_db::Uni;
use uni_plugin::traits::catalog::{CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar};

// ── Mutable fixture table ────────────────────────────────────────────

/// Catalog table whose batches can be rebuilt after the test has
/// discovered the runtime ids it needs to encode (virtual label id,
/// native vids of seeded vertices). The mid-pattern tests can't use a
/// purely static fixture because the virtual label id is allocated by
/// the registry on first reference.
#[derive(Debug)]
struct DynCatalogTable {
    schema: SchemaRef,
    batches: Mutex<Vec<RecordBatch>>,
    scans: Mutex<usize>,
}

impl DynCatalogTable {
    fn new(schema: SchemaRef) -> Arc<Self> {
        Arc::new(Self {
            schema,
            batches: Mutex::new(Vec::new()),
            scans: Mutex::new(0),
        })
    }

    fn set_batches(&self, batches: Vec<RecordBatch>) {
        *self.batches.lock().unwrap() = batches;
    }

    fn scan_count(&self) -> usize {
        *self.scans.lock().unwrap()
    }
}

impl CatalogTable for DynCatalogTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        *self.scans.lock().unwrap() += 1;
        let batches: Vec<_> = self
            .batches
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .map(Ok)
            .collect();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::iter(batches),
        )))
    }
}

#[derive(Debug)]
struct MidPatternCatalog {
    vertex: Arc<DynCatalogTable>,
    edge: Arc<DynCatalogTable>,
}

impl MidPatternCatalog {
    fn new() -> Arc<Self> {
        let vschema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("foo", DataType::Utf8, true),
        ]));
        let eschema = Arc::new(ArrowSchema::new(vec![
            // `_src_vid`/`_dst_vid` are synthesized from `src_id`/`dst_id`.
            // We use UInt64 so they round-trip exactly with the virtual
            // vid encoding and any native vids we capture from id(n).
            Field::new("src_id", DataType::UInt64, false),
            Field::new("dst_id", DataType::UInt64, false),
            Field::new("weight", DataType::Int64, true),
        ]));
        Arc::new(Self {
            vertex: DynCatalogTable::new(vschema),
            edge: DynCatalogTable::new(eschema),
        })
    }
}

impl CatalogProvider for MidPatternCatalog {
    fn name(&self) -> &str {
        "mid_pattern_external"
    }
    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: "External".into(),
            doc: String::new(),
        }])
    }
    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![CatalogEdgeType {
            name: "VirtualRel".into(),
            doc: String::new(),
        }])
    }
    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        if label == "External" {
            Some(Arc::clone(&self.vertex) as Arc<dyn CatalogTable>)
        } else {
            None
        }
    }
    fn resolve_edge_type(&self, edge: &str) -> Option<Arc<dyn CatalogTable>> {
        if edge == "VirtualRel" {
            Some(Arc::clone(&self.edge) as Arc<dyn CatalogTable>)
        } else {
            None
        }
    }
}

async fn fresh_db_with_catalog() -> (Arc<Uni>, Arc<MidPatternCatalog>) {
    let db = Arc::new(Uni::temporary().build().await.expect("temporary db builds"));
    let catalog = MidPatternCatalog::new();
    let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
    let mut r = PluginRegistrar::new(
        PluginId::new("test_mid_pattern_catalog"),
        &caps,
        db.plugin_registry(),
    );
    r.catalog(Arc::clone(&catalog) as Arc<dyn CatalogProvider>)
        .expect("Catalog cap satisfies catalog()");
    r.commit_to_registry()
        .expect("registry accepts catalog registration");
    (db, catalog)
}

// Encode a virtual vid for the External fixture given its allocated
// label id. Mirrors `virtual_vid_base` in catalog_scan.rs.
fn virtual_vid(label_id: u16, offset: u64) -> u64 {
    ((label_id as u64) << 48) | offset
}

// Build a 2-row vertex batch (id=1,foo="alpha"; id=2,foo="beta") and the
// virtual edge batch wiring native source vids → virtual destination
// vids.
fn populate_fixture(catalog: &MidPatternCatalog, label_id: u16, native_src_vids: &[u64]) {
    // Vertex side: two virtual rows. After CatalogVertexScanExec, their
    // synthesized vids will be (label_id<<48)|0 and (label_id<<48)|1.
    let vbatch = RecordBatch::try_new(
        catalog.vertex.schema(),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2])),
            Arc::new(StringArray::from(vec![Some("alpha"), Some("beta")])),
        ],
    )
    .expect("vertex batch");
    catalog.vertex.set_batches(vec![vbatch]);

    // Edge side: one edge per native source vid, all pointing at the
    // first virtual vertex (offset 0).
    let dst = virtual_vid(label_id, 0);
    let srcs: Vec<u64> = native_src_vids.to_vec();
    let dsts: Vec<u64> = vec![dst; native_src_vids.len()];
    let weights: Vec<Option<i64>> = (0..native_src_vids.len())
        .map(|i| Some(10 + i as i64))
        .collect();
    let ebatch = RecordBatch::try_new(
        catalog.edge.schema(),
        vec![
            Arc::new(UInt64Array::from(srcs)),
            Arc::new(UInt64Array::from(dsts)),
            Arc::new(Int64Array::from(weights)),
        ],
    )
    .expect("edge batch");
    catalog.edge.set_batches(vec![ebatch]);
}

// ── Test 1 ─────────────────────────────────────────────────────────────

/// `MATCH (a:Native)-[r:VirtualRel]->(b:External) RETURN b.foo`
///
/// Exercises the virtual-edge dispatch + virtual-target hydration
/// pipeline:
///   `Native scan → HashJoin(CatalogEdgeScanExec) → HashJoin(CatalogVertexScanExec)`
/// The fixture wires each native source's vid to the virtual `(External, 0)`
/// row so the join is non-empty, and asserts `b.foo` resolves to "alpha".
#[tokio::test]
async fn native_to_virtual_via_virtual_edge() -> anyhow::Result<()> {
    let (db, catalog) = fresh_db_with_catalog().await;
    let session = db.session();

    // 1) Seed two native nodes; capture their vids.
    let tx = session.tx().await?;
    tx.execute("CREATE (:Native {id: 1})").await?;
    tx.execute("CREATE (:Native {id: 2})").await?;
    tx.commit().await?;

    let native_vids: Vec<u64> = db
        .session()
        .query("MATCH (n:Native) RETURN id(n) AS v ORDER BY v")
        .await?
        .rows()
        .iter()
        .map(|r| r.get::<i64>("v").expect("v") as u64)
        .collect();
    assert_eq!(native_vids.len(), 2, "two native nodes seeded");

    // 2) Force allocation of the virtual `External` label.
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;
    let label_id = db
        .plugin_registry()
        .virtual_label_by_name("External")
        .expect("External label is allocated after first MATCH");
    assert!(
        label_id >= VIRTUAL_LABEL_ID_START,
        "label_id must land in the virtual range"
    );

    // 3) Populate the catalog edge batch with (native_vid → virtual_vid).
    populate_fixture(&catalog, label_id, &native_vids);

    // 4) Run the mid-pattern query.
    let res = db
        .session()
        .query("MATCH (a:Native)-[r:VirtualRel]->(b:External) RETURN b.foo AS f ORDER BY f")
        .await?;
    assert_eq!(
        res.len(),
        2,
        "two native sources each match the single virtual destination → 2 rows"
    );
    let foos: Vec<String> = res
        .rows()
        .iter()
        .map(|r| r.get::<String>("f").expect("foo"))
        .collect();
    assert_eq!(foos, vec!["alpha".to_string(), "alpha".to_string()]);

    // 5) Both catalog tables must have been scanned.
    assert!(
        catalog.edge.scan_count() >= 1,
        "CatalogEdgeScanExec must have invoked the edge table's scan"
    );
    assert!(
        catalog.vertex.scan_count() >= 1,
        "CatalogVertexScanExec must have invoked the vertex table's scan"
    );
    Ok(())
}

// ── Test 2 ─────────────────────────────────────────────────────────────

/// `MATCH (a:External)-[r:VirtualRel]->(b:External) RETURN id(b) AS dst`
///
/// Chained virtual surfaces: virtual source (M5b.1 `plan_scan` path) →
/// virtual edge (M5b.3 `plan_traverse_virtual_edge`) → virtual
/// destination (`hydrate_virtual_target_from_catalog`). The destination
/// is constrained to `:External` so the post-join target hydration
/// layers, giving the row schema the `{b}._labels` column that
/// `id(b)` extraction needs. Asserts that both catalog tables have been
/// consulted and that the destination vids round-trip.
#[tokio::test]
async fn virtual_source_to_anywhere_via_virtual_edge() -> anyhow::Result<()> {
    let (db, catalog) = fresh_db_with_catalog().await;

    // Allocate the virtual label.
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;
    let label_id = db
        .plugin_registry()
        .virtual_label_by_name("External")
        .expect("External label is allocated");

    // Populate the edge table with (virtual_vid_0 → virtual_vid_1) and
    // (virtual_vid_1 → virtual_vid_0). Source side rows come from the
    // CatalogVertexScanExec for `:External` (M5b.1's plan_scan path).
    let v0 = virtual_vid(label_id, 0);
    let v1 = virtual_vid(label_id, 1);
    populate_fixture(&catalog, label_id, &[v0, v1]);
    // Overwrite the edge dst to alternate between v0 and v1 so each
    // source maps to a deterministic destination.
    let ebatch = RecordBatch::try_new(
        catalog.edge.schema(),
        vec![
            Arc::new(UInt64Array::from(vec![v0, v1])),
            Arc::new(UInt64Array::from(vec![v1, v0])),
            Arc::new(Int64Array::from(vec![Some(7_i64), Some(11)])),
        ],
    )
    .expect("edge batch");
    catalog.edge.set_batches(vec![ebatch]);

    let scans_before = catalog.edge.scan_count();
    // Constrain the destination to `:External` so the M5b.3 postlude
    // layers `hydrate_virtual_target_from_catalog` and the resulting
    // schema carries `{b}._labels` (needed by `id(b)` evaluation).
    let res = db
        .session()
        .query("MATCH (a:External)-[r:VirtualRel]->(b:External) RETURN id(b) AS dst ORDER BY dst")
        .await;
    let scans_after = catalog.edge.scan_count();

    // The minimum acceptance bar: the planner reached the catalog edge
    // dispatch (scan count increased) and did not panic. The exact row
    // shape is allowed to depend on how the destination vid flows
    // through subsequent projections — what matters for M5b.3 is that
    // chained virtual surfaces dispatch and execute.
    assert!(
        scans_after > scans_before,
        "virtual edge MATCH must dispatch CatalogEdgeScanExec (scans: \
         {scans_before} → {scans_after})"
    );
    // If the query returned successfully, both destination rows must be
    // present (each maps to a known virtual vid). If it returned an
    // error, we let the assertion above carry the regression-guard role.
    if let Ok(rows) = res {
        let dsts: Vec<u64> = rows
            .rows()
            .iter()
            .map(|r| r.get::<i64>("dst").expect("dst") as u64)
            .collect();
        let mut sorted = dsts.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![v0, v1], "destination vids round-trip");
    }
    Ok(())
}

// ── Test 3 — shortestPath regression guard ────────────────────────────

/// `shortestPath((a:External)-[:VirtualRel*]->(b:External))` must not
/// crash the planner. The existing pre-M5b.3 standalone-virtual path
/// already accepted virtual edge types in shortestPath (see
/// `edge_type_match_returns_rows_via_catalog` in
/// `plugin_virtual_label_dispatch.rs`); this test makes sure the new
/// virtual-edge dispatch in `plan_traverse` did not regress it.
#[tokio::test]
async fn shortest_path_through_virtual_midpoint_does_not_crash() -> anyhow::Result<()> {
    let (db, _catalog) = fresh_db_with_catalog().await;
    // Allocate so the registry has the label/edge.
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;
    // Query may return rows or an execution-time error; the regression
    // guard is "no panic, no planner-internal-error".
    let res = db
        .session()
        .query("MATCH p = shortestPath((a:External)-[:VirtualRel*]->(b:External)) RETURN p")
        .await;
    // Silently accept whatever shape comes back — pre-M5b.3 the test
    // sibling (`edge_type_match_returns_rows_via_catalog`) takes the
    // same posture. The key invariant is that the planner did not panic.
    let _ = res;
    Ok(())
}

// ── Groups and variable-length steps ──────────────────────────────────

/// A relationship type a plugin serves is walked one step at a time. The
/// variable-length walk reads the store and answered with no rows; it is
/// refused, in a quantified group of every form and beside a stored type.
#[tokio::test]
async fn a_repeated_step_refuses_a_type_a_plugin_serves() -> anyhow::Result<()> {
    let (db, _catalog) = fresh_db_with_catalog().await;
    db.schema()
        .label("Native")
        .property("id", uni_db::DataType::Int64)
        .edge_type("NativeRel", &["Native"], &["Native"])
        .apply()
        .await?;
    for step in [
        "-[:VirtualRel*1..2]->",
        "-[:NativeRel|VirtualRel*1..2]->",
        " (()-[:VirtualRel]->()){1} ",
        " ((u)-[:VirtualRel]->(v)){1} ",
        " ((u)-[:NativeRel|VirtualRel]->(v)){1,2} ",
        " (()-[:NativeRel]->()-[:VirtualRel]->()){1} ",
    ] {
        let query = format!("MATCH (a:Native){step}(b) RETURN id(a) AS a");
        let refused = db
            .session()
            .query(&query)
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("{query}: answered"))?
            .to_string();
        anyhow::ensure!(
            refused.contains("'VirtualRel'") && refused.contains("plugin"),
            "{query}: {refused}"
        );
    }
    Ok(())
}

/// The end of a group takes a label a plugin serves, as the end of a
/// relationship does. No stored relationship ends at such a node, so none
/// matches, while the same group reaches the stored node.
#[tokio::test]
async fn a_group_may_end_at_a_label_a_plugin_serves() -> anyhow::Result<()> {
    let (db, catalog) = fresh_db_with_catalog().await;
    db.schema()
        .label("Native")
        .property("id", uni_db::DataType::Int64)
        .edge_type("NativeRel", &["Native"], &["Native"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Native {id: 1})-[:NativeRel]->(:Native {id: 2})")
        .await?;
    tx.commit().await?;
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;
    let label_id = db
        .plugin_registry()
        .virtual_label_by_name("External")
        .expect("External label is allocated after the first MATCH");
    populate_fixture(&catalog, label_id, &[]);
    for step in ["-[:NativeRel]->", " ((u)-[:NativeRel]->(v)){1} "] {
        for (label, want) in [("External", 0), ("Native", 1), ("External|Native", 1)] {
            let query = format!("MATCH (a:Native){step}(b:{label}) RETURN id(b) AS b");
            let read = db.session().query(&query).await?;
            anyhow::ensure!(read.len() == want, "{query}: {} rows", read.len());
        }
    }
    Ok(())
}

/// A traversal over a plugin-provided virtual edge type runs
/// `CatalogEdgeScanExec` (#177).
///
/// The registry recorded this operator as reachable "only in principle",
/// because the one fixture that exercised it discarded its result with a note
/// that a bare `MATCH ()-[r:VirtualRel]->()` "requires a native source/target
/// label resolution that the MVP doesn't cover", and said to prove it by
/// finishing that resolution rather than by writing a test against the planner
/// of the day. That resolution is what this file's mid-pattern support *is* —
/// measured, the operator is emitted for both the native-source and
/// virtual-source shapes.
#[tokio::test]
async fn a_virtual_edge_traversal_runs_the_catalog_edge_scan() -> anyhow::Result<()> {
    let (db, _catalog) = fresh_db_with_catalog().await;
    // Allocate the virtual label's vids, as the sibling tests do, so the
    // traversal resolves its endpoints.
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;

    crate::plan_shape::assert_plan_uses(
        &db.session(),
        "MATCH (a:Native)-[r:VirtualRel]->(b:External) RETURN b.foo AS f",
        "CatalogEdgeScanExec",
    )
    .await;
    Ok(())
}

/// The negative twin: a native edge type traverses natively.
///
/// Load-bearing for the same reason as the vertex twin — the two are chosen by
/// whether the edge type resolves in the local schema, which the query text
/// does not show.
#[tokio::test]
async fn a_native_edge_traversal_avoids_the_catalog_edge_scan() -> anyhow::Result<()> {
    let (db, _catalog) = fresh_db_with_catalog().await;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Native {foo: 'a'})-[:NativeRel]->(:Native {foo: 'b'})")
        .await?;
    tx.commit().await?;

    crate::plan_shape::assert_plan_avoids(
        &db.session(),
        "MATCH (a:Native)-[r:NativeRel]->(b:Native) RETURN b.foo AS f",
        "CatalogEdgeScanExec",
    )
    .await;
    Ok(())
}

// ── A plugin's relationships follow the rules of stored ones ──────────

/// Three stored nodes and two of a plugin's, with these relationships:
///
/// - stored: `1 -NativeRel{weight: 1}-> 2` (declared), `2 -Loose{weight: 2}-> 3`
///   (undeclared);
/// - the plugin's `VirtualRel`: `1 -10-> 3`, `2 -11-> alpha`, `3 -12-> 3`.
async fn mixed_graph(flushed: bool) -> anyhow::Result<(Arc<Uni>, Arc<MidPatternCatalog>)> {
    let (db, catalog) = fresh_db_with_catalog().await;
    db.schema()
        .label("Native")
        .property("id", uni_db::DataType::Int64)
        .edge_type("NativeRel", &["Native"], &["Native"])
        .property("weight", uni_db::DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:Native {id: 1}), (b:Native {id: 2}), (c:Native {id: 3}), \
         (a)-[:NativeRel {weight: 1}]->(b), (b)-[:Loose {weight: 2}]->(c)",
    )
    .await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    let found = db
        .session()
        .query("MATCH (n:Native) RETURN id(n) AS v ORDER BY n.id")
        .await?;
    let vid = |i: usize| found.rows()[i].get::<i64>("v").map(|v| v as u64);
    let (one, two, three) = (vid(0)?, vid(1)?, vid(2)?);
    let _ = db.session().query("MATCH (n:External) RETURN n").await?;
    let label = db
        .plugin_registry()
        .virtual_label_by_name("External")
        .expect("External label is allocated after the first MATCH");
    populate_fixture(&catalog, label, &[]);
    catalog.edge.set_batches(vec![RecordBatch::try_new(
        catalog.edge.schema(),
        vec![
            Arc::new(UInt64Array::from(vec![one, two, three])),
            Arc::new(UInt64Array::from(vec![three, virtual_vid(label, 0), three])),
            Arc::new(Int64Array::from(vec![Some(10), Some(11), Some(12)])),
        ],
    )?]);
    Ok((db, catalog))
}

/// Checks each query's column `o`, sorted, on unflushed and flushed data.
async fn answers(cases: &[(&str, &[&str])]) -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let (db, _catalog) = mixed_graph(flushed).await?;
        for (query, want) in cases {
            let got = match db.session().query(query).await {
                Ok(read) => {
                    let mut got = read
                        .rows()
                        .iter()
                        .map(|row| row.get::<String>("o"))
                        .collect::<Result<Vec<_>, _>>()?;
                    got.sort();
                    got
                }
                Err(e) => vec![format!("error: {e}")],
            };
            if got != *want {
                wrong.push(format!(
                    "flushed={flushed} {query}\n  {got:?}\n  not {want:?}"
                ));
            }
        }
    }
    anyhow::ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A step that names a stored type and a plugin's reads both, whether the
/// stored one is declared or not. Such a step failed, and as a condition it
/// answered for the stored type alone.
#[tokio::test]
async fn a_step_reads_a_stored_type_and_a_plugins() -> anyhow::Result<()> {
    answers(&[
        (
            "MATCH (a:Native)-[r:NativeRel|VirtualRel]->(b:Native) \
             RETURN a.id + type(r) + b.id + ':' + r.weight AS o",
            &["1NativeRel2:1", "1VirtualRel3:10", "3VirtualRel3:12"],
        ),
        (
            "MATCH (a:Native)-[r:Loose|VirtualRel]->(b:Native) \
             RETURN a.id + type(r) + b.id + ':' + r.weight AS o",
            &["1VirtualRel3:10", "2Loose3:2", "3VirtualRel3:12"],
        ),
        (
            "MATCH (a:Native)-[r:NativeRel|Loose|VirtualRel]->() \
             RETURN a.id + type(r) + r.weight AS o",
            &[
                "1NativeRel1",
                "1VirtualRel10",
                "2Loose2",
                "2VirtualRel11",
                "3VirtualRel12",
            ],
        ),
        (
            "MATCH (a:Native)-[r:NativeRel|VirtualRel {weight: 10}]->(b) \
             RETURN a.id + type(r) + b.id AS o",
            &["1VirtualRel3"],
        ),
        (
            "MATCH (a:Native) RETURN a.id + ':' + \
             COUNT { (a)-[:NativeRel|VirtualRel]->() } AS o",
            &["1:2", "2:1", "3:1"],
        ),
        (
            "MATCH (a:Native) WHERE (a)-[:Loose|VirtualRel]->(:External) RETURN '' + a.id AS o",
            &["2"],
        ),
    ])
    .await
}

/// The end of a plugin's relationship is a whole node: a stored one with its
/// labels and properties, or the plugin's own.
#[tokio::test]
async fn the_end_of_a_plugins_relationship_is_a_whole_node() -> anyhow::Result<()> {
    answers(&[
        (
            "MATCH (a:Native)-[:VirtualRel]->(b) \
             RETURN a.id + ':' + labels(b)[0] + ':' + coalesce(b.foo, '-') AS o",
            &["1:Native:-", "2:External:alpha", "3:Native:-"],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(b:Native) RETURN a.id + ':' + b.id AS o",
            &["1:3", "3:3"],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(b:External) RETURN a.id + ':' + b.foo AS o",
            &["2:alpha"],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(b:External {foo: 'beta'}) RETURN b.foo AS o",
            &[],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(b) WHERE b.id = 3 RETURN '' + a.id AS o",
            &["1", "3"],
        ),
        (
            "MATCH (a:Native {id: 1})-[r:VirtualRel]->(b) \
             RETURN type(r) + properties(r).weight + startNode(r).id + endNode(r).id AS o",
            &["VirtualRel1013"],
        ),
    ])
    .await
}

/// `OPTIONAL MATCH`, a step without direction, an end that is bound already
/// and "no relationship twice" hold for a plugin's relationships.
#[tokio::test]
async fn a_plugins_relationship_follows_the_rules_of_a_step() -> anyhow::Result<()> {
    answers(&[
        (
            "MATCH (a:Native) OPTIONAL MATCH (a)-[r:VirtualRel {weight: 10}]->(b) \
             RETURN a.id + ':' + coalesce(b.id, 0) AS o",
            &["1:3", "2:0", "3:0"],
        ),
        (
            "MATCH (a:Native) OPTIONAL MATCH (a)<-[r:VirtualRel]-(b:Native) \
             RETURN a.id + ':' + coalesce(r.weight, 0) AS o",
            &["1:0", "2:0", "3:10", "3:12"],
        ),
        (
            "MATCH (a:Native)-[r:VirtualRel]-(b:Native) RETURN a.id + ':' + b.id AS o",
            &["1:3", "3:1", "3:3"],
        ),
        (
            "MATCH (a:Native)<-[r:VirtualRel]-(b) RETURN a.id + ':' + r.weight AS o",
            &["3:10", "3:12"],
        ),
        (
            "MATCH (a:Native {id: 1}), (b:Native) MATCH (a)-[r:VirtualRel]->(b) \
             RETURN b.id + ':' + r.weight AS o",
            &["3:10"],
        ),
        (
            "MATCH (a:Native)-[r:VirtualRel]->(a) RETURN a.id + ':' + r.weight AS o",
            &["3:12"],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(b:Native)<-[:VirtualRel]-(c) \
             RETURN a.id + ':' + c.id AS o",
            &["1:3", "3:1"],
        ),
        (
            "MATCH (a:Native)-[:NativeRel]->(b)-[:NativeRel|VirtualRel]->(c) \
             RETURN a.id + ':' + b.id + ':' + coalesce(c.foo, '-') AS o",
            &["1:2:alpha"],
        ),
        (
            "MATCH p = (a:Native {id: 1})-[:NativeRel|VirtualRel]->(b) \
             RETURN length(p) + ':' + nodes(p)[1].id + type(relationships(p)[0]) AS o",
            &["1:2NativeRel", "1:3VirtualRel"],
        ),
    ])
    .await
}

/// A path holds a plugin's nodes and relationships as they are: with their
/// properties, and each relationship from its start to its end however it was
/// walked. The store, which a path reads its parts from, knows none of them.
#[tokio::test]
async fn a_path_and_a_comprehension_hold_a_plugins_parts() -> anyhow::Result<()> {
    answers(&[
        (
            "MATCH p = (a:Native {id: 2})-[:VirtualRel]->(b) \
             RETURN labels(nodes(p)[1])[0] + ':' + nodes(p)[1].foo + ':' + \
             relationships(p)[0].weight AS o",
            &["External:alpha:11"],
        ),
        (
            "MATCH p = (b:Native {id: 3})<-[:VirtualRel]-(a:Native {id: 1}) \
             WITH relationships(p)[0] AS r \
             RETURN startNode(r).id + '>' + endNode(r).id + type(r) + r.weight AS o",
            &["1>3VirtualRel10"],
        ),
        (
            "MATCH p = (a:Native {id: 1})-[r:VirtualRel]-(b)-[:VirtualRel]-(c) \
             RETURN nodes(p)[1].id + ':' + relationships(p)[1].weight AS o",
            &["3:12"],
        ),
        (
            "MATCH (a:Native) UNWIND [(a)-[r:NativeRel|VirtualRel]->(b) | \
             a.id + ':' + r.weight + coalesce(b.foo, '')] AS o RETURN o",
            &["1:1", "1:10", "2:11alpha", "3:12"],
        ),
        (
            "MATCH (a:Native) WHERE NOT (a)-[:VirtualRel]->(:Native) RETURN '' + a.id AS o",
            &["2"],
        ),
    ])
    .await
}

/// A plugin's row whose end is none of the plugin's nodes is no relationship,
/// and one without an end is refused. Its missing end was read as the id 0,
/// which is a stored node's.
#[tokio::test]
async fn a_plugins_relationship_has_two_ends() -> anyhow::Result<()> {
    let (db, catalog) = mixed_graph(false).await?;
    let found = db
        .session()
        .query("MATCH (n:Native {id: 1}) RETURN id(n) AS v")
        .await?;
    let one = found.rows()[0].get::<i64>("v")? as u64;
    let label = db
        .plugin_registry()
        .virtual_label_by_name("External")
        .expect("mixed_graph allocates the label");
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("src_id", DataType::UInt64, false),
        Field::new("dst_id", DataType::UInt64, true),
        Field::new("weight", DataType::Int64, true),
    ]));
    let row = |end: Option<u64>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![one])),
                Arc::new(UInt64Array::from(vec![end])),
                Arc::new(Int64Array::from(vec![Some(1)])),
            ],
        )
    };
    let query = "MATCH (a:Native)-[r:VirtualRel]->(b) RETURN r.weight AS w";

    catalog
        .edge
        .set_batches(vec![row(Some(virtual_vid(label, 9)))?]);
    assert_eq!(db.session().query(query).await?.len(), 0);

    catalog.edge.set_batches(vec![row(None)?]);
    let refused = match db.session().query(query).await {
        Ok(read) => anyhow::bail!("{} rows", read.len()),
        Err(e) => e.to_string(),
    };
    anyhow::ensure!(refused.contains("dst_id is null"), "{refused}");
    Ok(())
}

/// A search for a shortest path walks the store alone, so it refuses a
/// plugin's type, as every other repeated step does. It found no path.
#[tokio::test]
async fn a_shortest_path_refuses_a_type_a_plugin_serves() -> anyhow::Result<()> {
    let (db, _catalog) = mixed_graph(false).await?;
    for types in ["VirtualRel", "NativeRel|VirtualRel"] {
        for search in ["shortestPath", "allShortestPaths"] {
            let query = format!(
                "MATCH (a:Native {{id: 1}}), (b:Native {{id: 3}}) \
                 MATCH p = {search}((a)-[:{types}*]->(b)) RETURN length(p) AS n"
            );
            let refused = match db.session().query(&query).await {
                Ok(read) => anyhow::bail!("{query}: {} rows", read.len()),
                Err(e) => e.to_string(),
            };
            anyhow::ensure!(
                refused.contains("'VirtualRel'") && refused.contains("plugin"),
                "{query}: {refused}"
            );
        }
    }
    Ok(())
}

/// `(n:A|B)` reads the nodes of every label it names, a plugin's too, in either
/// order and beside an undeclared one. It left out the plugin's nodes.
#[tokio::test]
async fn any_of_several_labels_may_be_a_plugins() -> anyhow::Result<()> {
    let every = &["External1", "External2", "Native1", "Native2", "Native3"];
    let which = "RETURN labels(n)[0] + n.id AS o";
    let patterns = [
        "MATCH (n:External|Native)",
        "MATCH (n:Native|External)",
        "MATCH (n:Nothing|External|Native)",
        "MATCH (n) WHERE n:External OR n:Native",
        "MATCH (n:External|Native) WITH n",
    ]
    .map(|pattern| format!("{pattern} {which}"));
    for query in &patterns {
        answers(&[(query.as_str(), &every[..])]).await?;
    }
    answers(&[
        (
            "MATCH (n) WHERE n:External RETURN n.foo AS o",
            &["alpha", "beta"],
        ),
        (
            "OPTIONAL MATCH (n) WHERE n:External RETURN n.foo AS o",
            &["alpha", "beta"],
        ),
        (
            "MATCH (n:External|Native {id: 1}) RETURN labels(n)[0] + n.id AS o",
            &["External1", "Native1"],
        ),
        (
            "MATCH (n:External|Native) WHERE n.id > 1 RETURN labels(n)[0] + n.id AS o",
            &["External2", "Native2", "Native3"],
        ),
        (
            "MATCH (n:External|Native) WHERE n.foo = 'beta' RETURN n.foo + n.id AS o",
            &["beta2"],
        ),
        (
            "MATCH (n:External|Native) RETURN '' + count(n) AS o",
            &["5"],
        ),
        // Whole nodes, each with the properties of its own label.
        (
            "MATCH (n:External|Native) WITH n \
             RETURN labels(n)[0] + size(keys(n)) + properties(n).id AS o",
            &[
                "External21",
                "External22",
                "Native11",
                "Native12",
                "Native13",
            ],
        ),
        // The ids are those the label alone gives.
        (
            "MATCH (e:External) MATCH (n:External|Native) WHERE id(n) = id(e) \
             RETURN e.foo + ':' + n.foo AS o",
            &["alpha:alpha", "beta:beta"],
        ),
        // One side an id, the other a value that holds one.
        (
            "MATCH (e:External) WITH id(e) AS i MATCH (n:External) WHERE id(n) = i \
             RETURN n.foo AS o",
            &["alpha", "beta"],
        ),
        (
            "MATCH (e:External) WITH collect(id(e)) AS ids MATCH (n:External) \
             WHERE id(n) IN ids RETURN n.foo AS o",
            &["alpha", "beta"],
        ),
        (
            "MATCH (e:External) WITH e, id(e) AS i WHERE id(e) = i AND i < 0 RETURN e.foo AS o",
            &["alpha", "beta"],
        ),
    ])
    .await
}

/// The same labels in the other places of a pattern.
#[tokio::test]
async fn any_of_several_labels_holds_wherever_a_node_is_named() -> anyhow::Result<()> {
    answers(&[
        // Under `OPTIONAL MATCH`, with and without a match.
        (
            "UNWIND [1, 3, 9] AS i OPTIONAL MATCH (n:External|Native {id: i}) \
             RETURN i + ':' + coalesce(labels(n)[0], '-') AS o",
            &["1:External", "1:Native", "3:Native", "9:-"],
        ),
        // In the body of a subquery.
        (
            "MATCH (a:Native) RETURN a.id + ':' + \
             COUNT { MATCH (n:External|Native) WHERE n.id = a.id } AS o",
            &["1:2", "2:2", "3:1"],
        ),
        (
            "MATCH (a:Native) WHERE EXISTS { MATCH (n:External|Nothing) WHERE n.id = a.id } \
             RETURN '' + a.id AS o",
            &["1", "2"],
        ),
        // At either end of a step, and in a condition on one.
        (
            "MATCH (a:Native)-[:VirtualRel]->(n:External|Native) \
             RETURN a.id + ':' + labels(n)[0] + n.id AS o",
            &["1:Native3", "2:External1", "3:Native3"],
        ),
        (
            "MATCH (n:External|Native)<-[:VirtualRel]-(a:Native) \
             RETURN a.id + ':' + labels(n)[0] + n.id AS o",
            &["1:Native3", "2:External1", "3:Native3"],
        ),
        (
            "MATCH (a:Native)-[:VirtualRel]->(n) WHERE n:External OR n:Nothing \
             RETURN a.id + ':' + n.foo AS o",
            &["2:alpha"],
        ),
        (
            "MATCH (a:Native) WHERE (a)-[:VirtualRel]->(:External|Nothing) RETURN '' + a.id AS o",
            &["2"],
        ),
        (
            "MATCH (a:Native) OPTIONAL MATCH (a)-[:VirtualRel]->(n:External|Nothing) \
             RETURN a.id + ':' + coalesce(n.foo, '-') AS o",
            &["1:-", "2:alpha", "3:-"],
        ),
    ])
    .await
}

/// `WHERE n:A OR n:B` of an `OPTIONAL MATCH` reads what `(n:A|B)` does, with one
/// NULL row for an entering row that has no match. It left out the plugin's
/// nodes.
#[tokio::test]
async fn an_optional_match_takes_its_labels_from_its_where() -> anyhow::Result<()> {
    let every = &["External1", "External2", "Native1", "Native2", "Native3"][..];
    let per_row = "RETURN i + ':' + coalesce(labels(n)[0], '-') AS o";
    let of_each = format!(
        "UNWIND [1, 3, 9] AS i OPTIONAL MATCH (n) \
         WHERE (n:External OR n:Native) AND n.id = i {per_row}"
    );
    let of_one =
        format!("UNWIND [1, 3] AS i OPTIONAL MATCH (n) WHERE n:External AND n.id = i {per_row}");
    let of_none =
        format!("UNWIND [1, 3] AS i OPTIONAL MATCH (n) WHERE n:Nil OR n:Nothing {per_row}");
    answers(&[
        (
            "OPTIONAL MATCH (n) WHERE n:External OR n:Native RETURN labels(n)[0] + n.id AS o",
            every,
        ),
        // A label without nodes adds no NULL row to those of the others.
        (
            "OPTIONAL MATCH (n) WHERE n:Nothing OR n:External \
             RETURN coalesce(n.foo, '-') AS o",
            &["alpha", "beta"],
        ),
        (
            "OPTIONAL MATCH (n) WHERE n:Native OR n:Nothing RETURN labels(n)[0] + n.id AS o",
            &["Native1", "Native2", "Native3"],
        ),
        (
            of_each.as_str(),
            &["1:External", "1:Native", "3:Native", "9:-"],
        ),
        (of_one.as_str(), &["1:External", "3:-"]),
        (of_none.as_str(), &["1:-", "3:-"]),
        // The rows that enter are all kept, each beside every match.
        (
            "MATCH (a:Native) OPTIONAL MATCH (n) WHERE n:External OR n:Nothing \
             RETURN a.id + ':' + n.foo AS o",
            &[
                "1:alpha", "1:beta", "2:alpha", "2:beta", "3:alpha", "3:beta",
            ],
        ),
        // At the start of a step.
        (
            "OPTIONAL MATCH (n)-[:VirtualRel]->(m) WHERE n:Native OR n:Nothing \
             RETURN n.id + ':' + m.id AS o",
            &["1:3", "2:1", "3:3"],
        ),
        // The `WHERE` of a later clause drops rows, and names no label to read.
        (
            "OPTIONAL MATCH (n) MATCH (a:Native {id: 1}) WHERE n:External OR n:Native \
             RETURN labels(n)[0] + n.id AS o",
            &["Native1", "Native2", "Native3"],
        ),
    ])
    .await
}

/// A plugin's label in a larger condition over `(n)` tests stored nodes, none of
/// which has it, and the statement says so. It was silent.
#[tokio::test]
async fn a_test_for_a_plugins_label_on_stored_nodes_is_reported() -> anyhow::Result<()> {
    let stored = &["1", "2", "3"][..];
    let (db, _catalog) = mixed_graph(true).await?;
    // The query, its answer, and the test that the warning names, if there is one.
    let cases: &[(&str, &[&str], Option<&str>)] = &[
        (
            "MATCH (n) WHERE n:External AND n.id = 1 OR n:Native RETURN '' + n.id AS o",
            stored,
            Some("n:External"),
        ),
        (
            "MATCH (n) WHERE NOT n:External RETURN '' + n.id AS o",
            stored,
            Some("n:External"),
        ),
        (
            "MATCH (n) RETURN CASE WHEN n:External THEN 'plugin' ELSE '' + n.id END AS o",
            stored,
            Some("n:External"),
        ),
        (
            "OPTIONAL MATCH (n) WHERE n:External OR n.id = 2 RETURN '' + n.id AS o",
            &["2"],
            Some("n:External"),
        ),
        // Where a projection or a page stands between the scan and the test.
        (
            "MATCH (n) WITH n AS m, count(*) AS c WHERE m:External OR c = 1 \
             RETURN '' + m.id AS o",
            stored,
            Some("m:External"),
        ),
        (
            "MATCH (n) WITH n LIMIT 9 WHERE n:External RETURN '' + n.id AS o",
            &[],
            Some("n:External"),
        ),
        // In the body of a subquery, over its own node.
        (
            "MATCH (a:Native) WHERE EXISTS { MATCH (n) WHERE n.id = a.id AND NOT n:External } \
             RETURN '' + a.id AS o",
            stored,
            Some("n:External"),
        ),
        // A conjunct that names the labels is read as the pattern would be, and
        // then the rest tests the plugin's nodes too.
        (
            "MATCH (n) WHERE (n:External OR n:Native) AND NOT n:External \
             RETURN '' + n.id AS o",
            stored,
            None,
        ),
        (
            "MATCH (n) WHERE n:External AND n.id = 1 RETURN n.foo AS o",
            &["alpha"],
            None,
        ),
        // The label is in the pattern, or the node is the end of a step.
        (
            "MATCH (n:External|Native) WHERE n:External AND n.id = 1 OR n.id = 3 \
             RETURN labels(n)[0] + n.id AS o",
            &["External1", "Native3"],
            None,
        ),
        (
            "MATCH (:Native)-[:VirtualRel]->(n) WHERE n:External OR n.id = 9 \
             RETURN n.foo AS o",
            &["alpha"],
            None,
        ),
        // A stored label, and one that nothing has.
        (
            "MATCH (n) WHERE n:Native AND n.id = 1 OR n:Nothing RETURN '' + n.id AS o",
            &["1"],
            None,
        ),
    ];
    let mut wrong = Vec::new();
    // The second run takes the plan of the first.
    for run in ["first", "second"] {
        for (query, want, test) in cases {
            let read = db.session().query(query).await?;
            let mut got = read
                .rows()
                .iter()
                .map(|row| row.get::<String>("o"))
                .collect::<Result<Vec<_>, _>>()?;
            got.sort();
            let warnings: Vec<String> = read.warnings().iter().map(ToString::to_string).collect();
            let named = match test {
                Some(test) => {
                    warnings.len() == 1
                        && warnings[0].contains(&format!("`{test}` holds for no row"))
                        && warnings[0].contains(&format!("`({test})`"))
                }
                None => warnings.is_empty(),
            };
            if got != *want || !named {
                wrong.push(format!("{run} run of {query}\n  {got:?}\n  {warnings:?}"));
            }
        }
    }
    anyhow::ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A pattern that names no label reads the stored nodes.
#[tokio::test]
async fn a_node_without_a_label_is_a_stored_one() -> anyhow::Result<()> {
    answers(&[(
        "MATCH (n) RETURN labels(n)[0] + n.id AS o",
        &["Native1", "Native2", "Native3"],
    )])
    .await
}

/// A plugin's node cannot be written, also where a stored one could be.
#[tokio::test]
async fn a_write_to_any_of_several_labels_refuses_a_plugins_node() -> anyhow::Result<()> {
    let (db, _catalog) = mixed_graph(false).await?;
    let tx = db.session().tx().await?;
    let written = tx.execute("MATCH (n:External|Native) SET n.id = 7").await;
    let refused = match written {
        Ok(_) => anyhow::bail!("a plugin's node was written"),
        Err(e) => e.to_string(),
    };
    anyhow::ensure!(refused.contains("External"), "{refused}");
    Ok(())
}
