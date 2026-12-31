// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! No write route takes a label or edge type that a plugin serves.
//!
//! Reads of such a name go to the plugin's table, so a row the graph stored
//! under it was accepted and never read. Each route is tried on a name that no
//! query has read before: the outcome must not depend on who read first. The
//! plugin may be remote, so a statement asks about a name once, however many
//! rows it writes.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use uni_db::{DataType, EdgeData, PromotePattern, Uni, UniError, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::catalog::{
    CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable, Replacement, ReplacementRequest,
    ReplacementScanProvider,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginError, PluginId, PluginRegistrar};

/// The label and edge type the catalog serves, and the label the scan serves.
const LABEL: &str = "Outside";
const EDGE_TYPE: &str = "OUTSIDE";
const SCANNED: &str = "Scanned";

/// Serves [`LABEL`] and [`EDGE_TYPE`], as a scan [`SCANNED`]; keeps the names
/// it is asked about.
#[derive(Clone, Default)]
struct Provider {
    asked: Arc<Mutex<Vec<String>>>,
}

impl Provider {
    fn note(&self, name: &str) {
        self.asked.lock().unwrap().push(name.to_owned());
    }

    /// How often `name` was asked about since the last call.
    fn times_asked(&self, name: &str) -> usize {
        let asked = std::mem::take(&mut *self.asked.lock().unwrap());
        asked.iter().filter(|n| *n == name).count()
    }
}

/// A table of no rows.
#[derive(Debug)]
struct Empty;

impl CatalogTable for Empty {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(Schema::new(vec![Field::new("t", ArrowType::Utf8, true)]))
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        Ok(batch_into_stream(RecordBatch::new_empty(self.schema())))
    }
}

impl CatalogProvider for Provider {
    fn name(&self) -> &str {
        "outside"
    }

    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: LABEL.into(),
            doc: String::new(),
        }])
    }

    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![CatalogEdgeType {
            name: EDGE_TYPE.into(),
            doc: String::new(),
        }])
    }

    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        self.note(label);
        (label == LABEL).then(|| Arc::new(Empty) as Arc<dyn CatalogTable>)
    }

    fn resolve_edge_type(&self, edge: &str) -> Option<Arc<dyn CatalogTable>> {
        self.note(edge);
        (edge == EDGE_TYPE).then(|| Arc::new(Empty) as Arc<dyn CatalogTable>)
    }
}

impl ReplacementScanProvider for Provider {
    fn replace(&self, request: &ReplacementRequest<'_>) -> Option<Replacement> {
        match request {
            ReplacementRequest::Label(SCANNED) => Some(Replacement::CatalogTable(Arc::new(Empty))),
            _ => None,
        }
    }
}

/// Registers a fresh [`Provider`] as both a catalog and a replacement scan.
fn register(db: &Uni) -> Result<Provider, PluginError> {
    let provider = Provider::default();
    let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
    let mut r = PluginRegistrar::new(PluginId::new("outside"), &caps, db.plugin_registry());
    r.catalog(Arc::new(provider.clone()))?;
    r.replacement_scan(Arc::new(provider.clone()))?;
    r.commit_to_registry()?;
    provider.times_asked("");
    Ok(provider)
}

/// A database that declares `Native` and `LINK`.
async fn native() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Native")
        .property_nullable("id", DataType::Int64)
        .done()
        .edge_type("LINK", &["Native"], &["Native"])
        .apply()
        .await?;
    Ok(db)
}

/// [`native`] with two linked nodes, and [`Provider`].
async fn open() -> Result<(Uni, Provider)> {
    let db = native().await?;
    run(&db, "CREATE (:Native {id: 1})-[:LINK]->(:Native {id: 2})").await?;
    let provider = register(&db)?;
    Ok((db, provider))
}

async fn run(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

/// Requires that `got` is the refusal of a plugin's name.
fn refused<T, E: Into<anyhow::Error>>(route: &str, got: Result<T, E>) -> Result<()> {
    let Err(err) = got.map_err(Into::<anyhow::Error>::into) else {
        bail!("{route}: accepted");
    };
    let typed = err.downcast_ref::<UniError>();
    assert!(
        matches!(typed, Some(UniError::InvalidArgument { .. })),
        "{route}: {err:?}"
    );
    let msg = format!("{err:#}");
    assert!(
        msg.contains("virtual") && msg.contains("read-only"),
        "{route}: {msg}"
    );
    Ok(())
}

fn row() -> HashMap<String, Value> {
    HashMap::from([("t".to_owned(), Value::from("x"))])
}

/// Every Cypher clause that gives a node a label or creates an edge.
///
/// Also where the clause would write no row: the names are in the statement.
#[tokio::test]
async fn cypher_refuses_a_claimed_name() -> Result<()> {
    let (db, provider) = open().await?;
    let mut cases = Vec::new();
    for label in [LABEL, SCANNED] {
        for write in [
            "CREATE (:$X)",
            "MERGE (:$X {id: 1})",
            "FOREACH (i IN [1, 2] | CREATE (:$X))",
            "MATCH (n:Native) SET n:$X",
            "MATCH (n:Native) WHERE false SET n:$X",
            "MATCH (n:Native) SET n.id = 5, n:Other:$X",
            "MERGE (n:Native {id: 1}) ON MATCH SET n:$X",
            "MERGE (n:Native {id: 9}) ON CREATE SET n:$X",
            "MATCH (n:Native) FOREACH (i IN [1, 2] | SET n:$X)",
            "FOREACH (i IN [1] | MERGE (n:Native {id: 9}) ON CREATE SET n:$X)",
            "MATCH (n:Native) CALL { WITH n SET n:$X }",
        ] {
            cases.push((write.replace("$X", label), label));
        }
    }
    for write in [
        "MATCH (n:Native) CREATE (n)-[:$X]->(n)",
        "MATCH (n:Native) MERGE (n)-[:$X]->(n)",
        "MATCH (n:Native) FOREACH (i IN [1, 2] | CREATE (n)-[:$X]->(n))",
    ] {
        cases.push((write.replace("$X", EDGE_TYPE), EDGE_TYPE));
    }
    for (write, name) in &cases {
        // The setting is about what a session reads.
        for replacement_scans in [false, true] {
            provider.times_asked(name);
            let session = db.session();
            session.set_replacement_scans(replacement_scans);
            let tx = session.tx().await?;
            refused(write, tx.execute(write).await)?;
            assert_eq!(provider.times_asked(name), 1, "{write}: times asked");
            tx.rollback();
        }
    }
    Ok(())
}

/// A name nobody serves is asked about once, whatever number of rows is
/// written, and is then the graph's to write.
#[tokio::test]
async fn a_free_name_is_asked_about_once_per_statement() -> Result<()> {
    let (db, provider) = open().await?;
    for write in [
        "UNWIND range(1, 50) AS i CREATE (:Free {i: i})",
        "CREATE (:Free) CREATE (:Free)",
        "UNWIND range(1, 50) AS i MATCH (n:Native) SET n:Free",
        "MATCH (n:Native) CALL { WITH n SET n:Free }",
        "MATCH (n:Native) CALL { WITH n CREATE (:Free) }",
        "MATCH (n:Native) FOREACH (i IN range(1, 50) | CREATE (:Free))",
    ] {
        provider.times_asked("Free");
        run(&db, write).await?;
        assert_eq!(provider.times_asked("Free"), 1, "{write}");
    }
    // A declared name is the graph's own: nothing to ask.
    run(&db, "UNWIND range(1, 50) AS i CREATE (:Native {id: i})").await?;
    assert_eq!(provider.times_asked("Native"), 0);
    Ok(())
}

/// A plan made before the plugin came is not run after it.
///
/// A transaction reuses the plan of a statement it has seen, and a prepared
/// statement its own: both would skip the refusal, or read the graph where a
/// new statement reads the plugin's table.
#[tokio::test]
async fn a_plan_older_than_the_plugin_is_not_reused() -> Result<()> {
    let db = native().await?;
    run(&db, "CREATE (:Native {id: 1})").await?;
    let writes = [
        "CREATE (:Outside {t: 'x'})",
        "MATCH (n:Native) SET n:Outside",
        "MATCH (n:Native) CREATE (n)-[:OUTSIDE]->(n)",
    ];
    for write in writes {
        run(&db, write).await?;
    }
    let read = "MATCH (n:Outside) RETURN n.t AS t";
    let session = db.session();
    let prepared = session.prepare(read).await?;
    assert_eq!(prepared.execute(&[]).await?.len(), 2);
    assert_eq!(session.query(read).await?.len(), 2);

    register(&db)?;
    for write in writes {
        refused(write, run(&db, write).await)?;
    }
    assert_eq!(session.query(read).await?.len(), 0, "the plugin's table");
    assert_eq!(prepared.execute(&[]).await?.len(), 0, "the plugin's table");
    Ok(())
}

/// What a Locy program derives, in a transaction and as a fact set applied
/// later. Facts with a new node are written one statement each.
#[tokio::test]
async fn derived_facts_refuse_a_claimed_name() -> Result<()> {
    let program = |edge_type: &str, label: &str| {
        format!(
            "CREATE RULE mk AS MATCH (p:Native) \
             DERIVE (p)-[:{edge_type}]->(NEW s:{label}) \n DERIVE mk"
        )
    };
    let says_read_only = |route: &str, got: Result<(), UniError>| {
        let msg = format!("{:#}", anyhow::Error::from(got.expect_err(route)));
        assert!(msg.contains("read-only"), "{route}: {msg}");
    };

    let db = native().await?;
    run(&db, "UNWIND range(1, 5) AS i CREATE (:Native {id: i})").await?;
    let session = db.session();
    let claimed = [(EDGE_TYPE, "Free"), ("FREE", LABEL), ("FREE", SCANNED)];
    let mut early = Vec::new();
    for (edge_type, label) in claimed {
        let result = session.locy(&program(edge_type, label)).await?;
        early.push(result.derived_fact_set.clone().expect("a fact set"));
    }
    let free = session.locy(&program("FREE", "Free")).await?;
    let free = free.derived_fact_set.clone().expect("a fact set");

    let provider = register(&db)?;
    for facts in early {
        let tx = session.tx().await?;
        says_read_only("apply", tx.apply(facts).await.map(drop));
        tx.rollback();
    }
    for (edge_type, label) in claimed {
        let tx = session.tx().await?;
        let got = tx.locy(&program(edge_type, label)).await;
        says_read_only("Transaction::locy", got.map(drop));
        tx.rollback();
    }

    provider.times_asked("");
    let tx = session.tx().await?;
    tx.apply(free).await?;
    assert_eq!(provider.times_asked("Free"), 1, "apply");
    tx.locy(&program("FREE", "Free")).await?;
    assert_eq!(provider.times_asked("Free"), 1, "Transaction::locy");
    tx.rollback();
    Ok(())
}

/// The bulk inserts of a transaction, the bulk writer and the appender.
#[tokio::test]
async fn bulk_loads_refuse_a_claimed_name() -> Result<()> {
    let (db, provider) = open().await?;
    let session = db.session();
    let tx = session.tx().await?;
    let vids = tx
        .bulk_insert_vertices("Native", vec![HashMap::new(), HashMap::new()])
        .await?;
    tx.commit().await?;
    let tx = session.tx().await?;
    provider.times_asked("");

    for label in [LABEL, SCANNED] {
        let got = tx.bulk_insert_vertices(label, vec![row(); 20]).await;
        refused("bulk_insert_vertices", got)?;
        assert_eq!(provider.times_asked(label), 1, "bulk_insert_vertices");

        let got = tx
            .bulk_insert_vertices_labeled(&["Native", label], vec![row(); 20])
            .await;
        refused("bulk_insert_vertices_labeled", got)?;
        assert_eq!(provider.times_asked(label), 1, "labeled");

        let mut bulk = tx.bulk_writer().build()?;
        let got = bulk.insert_vertices(label, vec![row(); 20]).await;
        refused("BulkWriter::insert_vertices", got)?;
        assert_eq!(provider.times_asked(label), 1, "BulkWriter vertices");
        bulk.abort().await?;

        let mut appender = tx.appender(label).batch_size(1).build()?;
        refused("StreamingAppender::append", appender.append(row()).await)?;
        assert_eq!(provider.times_asked(label), 1, "append");
        appender.abort().await?;

        let mut appender = tx.appender(label).batch_size(2).build()?;
        let schema = Arc::new(Schema::new(vec![Field::new("t", ArrowType::Utf8, true)]));
        let cells = Arc::new(StringArray::from(vec!["a", "b"]));
        let batch = RecordBatch::try_new(schema, vec![cells])?;
        let got = appender.write_batch(&batch).await;
        refused("StreamingAppender::write_batch", got)?;
        assert_eq!(provider.times_asked(label), 1, "write_batch");
        appender.abort().await?;
    }

    let edges = vec![(vids[0], vids[1], HashMap::new()); 20];
    refused(
        "bulk_insert_edges",
        tx.bulk_insert_edges(EDGE_TYPE, edges).await,
    )?;
    assert_eq!(provider.times_asked(EDGE_TYPE), 1, "bulk_insert_edges");
    let mut bulk = tx.bulk_writer().build()?;
    let edge = EdgeData::new(vids[0], vids[1], HashMap::new());
    let got = bulk.insert_edges(EDGE_TYPE, vec![edge]).await;
    refused("BulkWriter::insert_edges", got)?;
    assert_eq!(provider.times_asked(EDGE_TYPE), 1, "BulkWriter edges");
    bulk.abort().await?;
    tx.rollback();
    Ok(())
}

/// `COPY .. FROM` a file, for a label and for an edge type.
#[tokio::test]
async fn copy_from_refuses_a_claimed_name() -> Result<()> {
    let (db, provider) = open().await?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("in.csv");
    std::fs::write(&file, "t\na\nb\nc\n")?;
    for name in [LABEL, SCANNED, EDGE_TYPE] {
        provider.times_asked(name);
        let copy = format!("COPY {name} FROM '{}'", crate::paths::slashed(&file));
        refused(&copy, db.session().run(&copy).await)?;
        // As a label, and as an edge type: an undeclared name may be either.
        assert!(provider.times_asked(name) <= 2, "{copy}: once per row");
    }
    run(
        &db,
        &format!("COPY Free FROM '{}'", crate::paths::slashed(&file)),
    )
    .await?;
    let rows = db.session().query("MATCH (n:Free) RETURN n.t").await?;
    assert_eq!(rows.len(), 3);
    Ok(())
}

/// Rows a fork held before the plugin came are not promoted to primary.
#[tokio::test]
async fn a_fork_promotes_no_claimed_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE (:Native {id: 1})").await?;
    db.flush().await?;
    {
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute("UNWIND range(1, 5) AS i CREATE (:Outside)-[:OUTSIDE]->(:Scanned)")
            .await?;
        tx.commit().await?;
    }
    let provider = register(&db)?;
    for (name, pattern) in [
        (LABEL, PromotePattern::label(LABEL)),
        (SCANNED, PromotePattern::label(SCANNED)),
        (EDGE_TYPE, PromotePattern::edge_type(EDGE_TYPE)),
    ] {
        provider.times_asked(name);
        let patterns = [PromotePattern::label("Native"), pattern];
        refused(name, db.promote_from_fork("f", &patterns).await)?;
        assert_eq!(provider.times_asked(name), 1, "{name}");
    }
    Ok(())
}

/// Every way to declare a label or an edge type, on primary and on a fork.
#[tokio::test]
async fn declarations_refuse_a_claimed_name() -> Result<()> {
    // Schema files of databases without the plugin.
    let dir = tempfile::tempdir()?;
    let mut files = Vec::new();
    for label in [LABEL, SCANNED] {
        let other = native().await?;
        other.schema().label(label).apply().await?;
        let file = dir.path().join(format!("{label}.json"));
        other.save_schema(&file).await?;
        files.push((label, file));
    }

    let (db, provider) = open().await?;
    let asked_once = |route: &str, name: &str| {
        assert_eq!(provider.times_asked(name), 1, "{route}: times asked");
    };
    for (label, file) in &files {
        provider.times_asked("");
        refused("load_schema", db.load_schema(file).await)?;
        asked_once("load_schema", label);
    }
    for label in [LABEL, SCANNED] {
        refused("SchemaBuilder", db.schema().label(label).apply().await)?;
        asked_once("SchemaBuilder", label);
        for ddl in [
            format!("CREATE LABEL {label} (x INT)"),
            format!("CALL uni.schema.createLabel('{label}', {{}})"),
        ] {
            refused(&ddl, db.session().run(&ddl).await)?;
            asked_once(&ddl, label);
        }
        let constraint = format!("CREATE CONSTRAINT c ON (n:{label}) ASSERT n.t IS UNIQUE");
        refused(&constraint, db.session().run(&constraint).await)?;
        asked_once(&constraint, label);
        assert!(!db.label_exists(label).await?, "{label} was declared");
    }

    let ends: &[&str] = &["Native"];
    provider.times_asked("");
    let got = db.schema().edge_type(EDGE_TYPE, ends, ends).apply().await;
    refused("SchemaBuilder", got)?;
    asked_once("SchemaBuilder", EDGE_TYPE);
    for ddl in [
        "CREATE EDGE TYPE OUTSIDE FROM Native TO Native",
        "CALL uni.schema.createEdgeType('OUTSIDE', ['Native'], ['Native'], {})",
        "CREATE CONSTRAINT c ON ()-[r:OUTSIDE]-() ASSERT r.t IS UNIQUE",
    ] {
        refused(ddl, db.session().run(ddl).await)?;
        asked_once(ddl, EDGE_TYPE);
    }
    assert!(!db.edge_type_exists(EDGE_TYPE).await?);

    let fork = db.session().fork("f").await?;
    for label in [LABEL, SCANNED] {
        provider.times_asked("");
        let builder = fork.fork_schema().label("Fine").label(label);
        refused("fork_schema", builder.apply().await)?;
        asked_once("fork_schema", label);
    }
    let builder = fork.fork_schema().edge_type(EDGE_TYPE, ends, ends);
    refused("fork_schema", builder.apply().await)?;
    // Refused before the first change of the batch is made.
    fork.fork_schema().label("Fine").apply().await?;
    Ok(())
}

/// A catalog is refused if it serves a name the graph, or an open fork of it,
/// declares; nothing of its plugin is then registered.
#[tokio::test]
async fn a_catalog_of_a_declared_name_is_refused() -> Result<()> {
    let ends: &[&str] = &["Native"];
    let db = Uni::in_memory().build().await?;
    db.schema().label("Native").apply().await?;
    let fork = db.session().fork("f").await?;
    fork.fork_schema().label(LABEL).apply().await?;
    let got = register(&db);
    assert!(
        matches!(&got, Err(PluginError::NameDeclared { name, .. }) if name == LABEL),
        "declared on a fork: {:?}",
        got.err()
    );

    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Native")
        .done()
        .edge_type(EDGE_TYPE, ends, ends)
        .apply()
        .await?;
    let got = register(&db);
    assert!(
        matches!(&got, Err(PluginError::NameDeclared { name, .. }) if name == EDGE_TYPE),
        "declared edge type: {:?}",
        got.err()
    );
    let catalogs = db.plugin_registry().catalogs();
    assert!(catalogs.iter().all(|c| c.name() != "outside"));
    let scanned = ReplacementRequest::Label(SCANNED);
    let scans = db.plugin_registry().replacement_scans();
    assert!(scans.iter().all(|s| s.replace(&scanned).is_none()));
    run(&db, "CREATE (a:Native) CREATE (a)-[:OUTSIDE]->(:Native)").await?;
    Ok(())
}
