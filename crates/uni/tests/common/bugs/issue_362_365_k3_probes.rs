// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! K3 probes from the #362-#365 class audit: planners and executors built
//! from scratch lose configuration. Each test asserts the correct behaviour,
//! so a failure confirms the defect. Every oracle is a fresh count read after
//! the operation.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(issue_362_365_class)'

// Rust guideline compliant

#![allow(clippy::all)]

use std::sync::Arc;

use anyhow::Result;
use uni_db::{DataType, Uni, UniConfig, Value};

fn no_flush() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    }
}

async fn count(db: &Uni, q: &str) -> Result<i64> {
    let r = db.session().query(q).await?;
    Ok(r.rows()[0].get::<i64>("c")?)
}

async fn exec(db: &Uni, q: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(q).await?;
    tx.commit().await?;
    Ok(())
}

// ── 4. prepared / PROFILE plan without params ────────────────────────────────

async fn five_p() -> Result<Uni> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    exec(&db, "UNWIND range(1, 5) AS i CREATE (:P {p: i})").await?;
    Ok(db)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p4_prepared_limit_param() -> Result<()> {
    let db = five_p().await?;
    let session = db.session();
    let prepared = session.prepare("MATCH (n:P) RETURN n LIMIT $k").await;
    let rows = match &prepared {
        Ok(p) => p.execute(&[("k", Value::Int(2))]).await.map(|r| r.len()),
        Err(e) => Err(anyhow::anyhow!("prepare failed: {e}").into()),
    };
    eprintln!(
        "[p4 prepared] {:?}",
        rows.as_ref().map_err(|e| e.to_string())
    );
    assert_eq!(rows.map_err(|e| anyhow::anyhow!("{e}"))?, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p4_profile_limit_param() -> Result<()> {
    let db = five_p().await?;
    let session = db.session();
    let control = session
        .query_with("MATCH (n:P) RETURN n LIMIT $k")
        .param("k", 2)
        .fetch_all()
        .await
        .map(|r| r.len());
    let profiled = session
        .query_with("MATCH (n:P) RETURN n LIMIT $k")
        .param("k", 2)
        .profile()
        .await
        .map(|(r, _)| r.len());
    eprintln!(
        "[p4 profile] control={:?} profile={:?}",
        control.as_ref().map_err(|e| e.to_string()),
        profiled.as_ref().map_err(|e| e.to_string())
    );
    assert_eq!(control?, 2, "control: fetch_all honours LIMIT $k");
    assert_eq!(profiled?, 2, "PROFILE must honour LIMIT $k");
    Ok(())
}

/// The values a `RETURN n.p AS k …` query yields, in row order.
fn ks(rows: &uni_db::QueryResult) -> Result<Vec<i64>> {
    rows.rows()
        .iter()
        .map(|r| r.get::<i64>("k").map_err(Into::into))
        .collect()
}

/// PROFILE planned without the statement's parameters failed on a `SKIP $n`
/// after `ORDER BY` ("not a constant integer expression"), as it did on
/// `LIMIT $k`. Each query is compared, row for row, with the same query run
/// through `fetch_all`, and with the expected values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p4_profile_skip_param() -> Result<()> {
    let db = five_p().await?;
    let session = db.session();
    let cases: [(&str, Vec<(&str, i64)>, Vec<i64>); 3] = [
        (
            "MATCH (n:P) RETURN n.p AS k ORDER BY k SKIP $n",
            vec![("n", 1)],
            vec![2, 3, 4, 5],
        ),
        (
            "MATCH (n:P) RETURN n.p AS k ORDER BY k LIMIT $m",
            vec![("m", 2)],
            vec![1, 2],
        ),
        (
            "MATCH (n:P) RETURN n.p AS k ORDER BY k SKIP $n LIMIT $m",
            vec![("n", 1), ("m", 2)],
            vec![2, 3],
        ),
    ];
    for (q, params, expected) in cases {
        let mut control = session.query_with(q);
        let mut profiled = session.query_with(q);
        for (name, v) in &params {
            control = control.param(*name, *v);
            profiled = profiled.param(*name, *v);
        }
        let control = ks(&control.fetch_all().await?)?;
        let profiled = match profiled.profile().await {
            Ok((rows, _)) => ks(&rows)?,
            Err(e) => panic!("PROFILE of `{q}` failed: {e}"),
        };
        assert_eq!(control, expected, "control `{q}`");
        assert_eq!(profiled, expected, "PROFILE `{q}`");
    }
    Ok(())
}

// ── 5. Locy on a read-only handle is L0-blind ────────────────────────────────

#[cfg(all(unix, feature = "failpoints"))]
const P5_CHILD: &str = "bugs::issue_362_365_k3_probes::issue_362_365_class_p5_child_resilience";

#[cfg(all(unix, feature = "failpoints"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "internal: child process entry point for the abort harness"]
async fn issue_362_365_class_p5_child_resilience() {
    let Some((_scenario, path)) = crate::crash_harness::child_env() else {
        return;
    };
    let db = Uni::open(path.to_string_lossy())
        .config(no_flush())
        .build()
        .await
        .unwrap();
    db.schema()
        .label("P")
        .property("p", DataType::Int64)
        .apply()
        .await
        .unwrap();
    exec(&db, "CREATE (:P {p: 0})").await.unwrap();
    db.flush().await.unwrap();
    exec(&db, "UNWIND [1, 2, 3] AS i CREATE (:P {p: i})")
        .await
        .unwrap();
    std::process::abort();
}

#[cfg(all(unix, feature = "failpoints"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p5_read_only_locy_sees_wal_rows_resilience() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    crate::crash_harness::run_child_async(P5_CHILD, "wal-only", &path).await;

    let db = Uni::open(path.to_string_lossy())
        .config(no_flush())
        .read_only()
        .build()
        .await?;
    let cypher = count(&db, "MATCH (n:P) RETURN count(n) AS c").await?;
    let locy = db
        .session()
        .locy("CREATE RULE ps AS MATCH (n:P) YIELD KEY n")
        .await?;
    let locy_n = locy
        .derived_rules()
        .await?
        .get("ps")
        .map(Vec::len)
        .unwrap_or(0) as i64;
    eprintln!("[p5 read-only] cypher count={cypher} locy rows={locy_n}");
    assert_eq!(
        cypher, 4,
        "control: Cypher sees the flushed row and the 3 WAL rows"
    );
    assert_eq!(
        locy_n, cypher,
        "Locy on a read-only handle must see WAL-replayed rows"
    );
    Ok(())
}

// ── 6. declared procedure executor bypasses strict_schema ───────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p6_declared_procedure_honours_strict_schema() -> Result<()> {
    use uni_plugin::traits::connector::Principal;
    use uni_plugin::{Capability, CapabilitySet};

    let db = Uni::in_memory()
        .config(UniConfig {
            strict_schema: true,
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let mut caps = CapabilitySet::new();
    caps.insert(Capability::ProcedureWrites);
    let principal = Arc::new(Principal {
        id: "admin".to_owned(),
        groups: vec!["admin".to_owned()],
        capabilities: caps,
    });
    let s = db.session().with_principal(principal);

    let direct = exec(&db, "CREATE (:Undeclared {x: 1})").await;

    let tx = s.tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareProcedure(
            'mycorp.mkundeclared',
            'CREATE (m:Undeclared {x: 2})',
            'WRITE',
            '[]',
            '[]'
        )"#,
    )
    .await?;
    tx.commit().await?;

    let via_proc = async {
        let tx = s.tx().await?;
        tx.execute("CALL mycorp.mkundeclared()").await?;
        tx.commit().await?;
        anyhow::Ok(())
    }
    .await;
    let n = count(&db, "MATCH (n:Undeclared) RETURN count(n) AS c").await?;
    eprintln!(
        "[p6 strict] direct err={:?}; via procedure err={:?}; :Undeclared count={n}",
        direct.as_ref().err().map(|e| e.to_string()),
        via_proc.as_ref().err().map(|e| e.to_string())
    );
    assert!(
        direct.is_err(),
        "control: strict_schema refuses a direct write"
    );
    assert!(
        via_proc.is_err(),
        "strict_schema must refuse the write inside a declared procedure"
    );
    assert_eq!(n, 0, "no undeclared node may exist under strict_schema");
    Ok(())
}

// ── 7. subquery planner without the plugin registry ──────────────────────────

mod catalog {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema, SchemaRef};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::logical_expr::Expr;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::stream;
    use uni_db::Uni;
    use uni_plugin::traits::catalog::{
        CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable,
    };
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
            "probe"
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

    pub async fn db() -> Uni {
        let db = Uni::temporary().build().await.expect("db");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("batch");
        let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
        let mut r = PluginRegistrar::new(
            PluginId::new("probe_catalog_362_365"),
            &caps,
            db.plugin_registry(),
        );
        r.catalog(Arc::new(Catalog {
            table: Arc::new(Table { schema, batch }),
        }) as Arc<dyn CatalogProvider>)
            .expect("catalog");
        r.commit_to_registry().expect("registry");
        db
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_362_365_class_p7_subquery_resolves_catalog_label() -> Result<()> {
    let db = catalog::db().await;
    let direct = count(&db, "MATCH (n:CatLabel) RETURN count(n) AS c").await;
    let count_sub = count(&db, "RETURN COUNT { MATCH (n:CatLabel) } AS c").await;
    let exists = db
        .session()
        .query("RETURN EXISTS { MATCH (n:CatLabel) } AS c")
        .await
        .map(|r| r.rows()[0].value("c").cloned());
    let call_sub = count(
        &db,
        "CALL { MATCH (n:CatLabel) RETURN count(n) AS c } RETURN c",
    )
    .await;
    eprintln!(
        "[p7 catalog] direct={:?} COUNT{{}}={:?} EXISTS{{}}={:?} CALL{{}}={:?}",
        direct.as_ref().map_err(|e| e.to_string()),
        count_sub.as_ref().map_err(|e| e.to_string()),
        exists.as_ref().map_err(|e| e.to_string()),
        call_sub.as_ref().map_err(|e| e.to_string())
    );
    assert_eq!(direct?, 3, "control: the catalog label resolves to 3 rows");
    assert_eq!(count_sub?, 3, "COUNT {{}} must resolve the catalog label");
    assert_eq!(
        exists?,
        Some(Value::Bool(true)),
        "EXISTS {{}} must resolve the catalog label"
    );
    assert_eq!(call_sub?, 3, "CALL {{}} must resolve the catalog label");
    db.shutdown().await?;
    Ok(())
}
