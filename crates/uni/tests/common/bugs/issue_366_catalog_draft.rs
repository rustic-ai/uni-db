// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! K1, catalog half: a DDL that reports `Err` must leave no trace in the
//! catalog, live or on disk.
//!
//! Every probe follows one shape: run a DDL that fails part-way, check the
//! live catalog, commit an unrelated write (whose `save_if_dirty` would
//! persist a dirty catalog), reopen, and check again.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(issue_366_catalog)'
//! The save-failure probes need `--features failpoints`.

// Rust guideline compliant

use std::path::Path;

use anyhow::{Result, ensure};
use uni_db::{DataType, Session, Uni, UniConfig};

async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_string_lossy())
        .config(UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?)
}

async fn create(s: &Session, n: i64) -> Result<()> {
    let tx = s.tx().await?;
    tx.execute(&format!("CREATE (:Probe {{n: {n}}})")).await?;
    tx.commit().await?;
    Ok(())
}

/// What a probe looks for after the failed DDL.
#[derive(Clone, Copy)]
enum Element {
    Label(&'static str),
    EdgeType(&'static str),
    Index(&'static str),
}

impl Element {
    async fn exists(self, db: &Uni) -> Result<bool> {
        match self {
            Self::Label(name) => Ok(db.label_exists(name).await?),
            Self::EdgeType(name) => Ok(db.edge_type_exists(name).await?),
            Self::Index(name) => Ok(db
                .schema_manager()
                .schema()
                .indexes
                .iter()
                .any(|i| i.name() == name)),
        }
    }
}

/// Opens a store with a declared `Probe` label, runs `setup` then the failing
/// `ddl`, commits an unrelated write and reopens. Returns whether `element`
/// existed right after the failure and after the reopen.
async fn probe<F, Fut>(element: Element, ddl: F) -> Result<(bool, bool)>
where
    F: FnOnce(Uni) -> Fut,
    Fut: std::future::Future<Output = (Uni, Result<()>)>,
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let live_after_err;
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        let (db, r) = ddl(db).await;
        eprintln!("[issue_366_catalog] ddl error: {:?}", r.as_ref().err());
        ensure!(r.is_err(), "the probe's DDL must fail");
        live_after_err = element.exists(&db).await?;
        create(&db.session(), 1).await?;
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let reopened = element.exists(&db).await?;
    db.shutdown().await?;
    eprintln!(
        "[issue_366_catalog] exists: live_after_err={live_after_err} after_reopen={reopened}"
    );
    Ok((live_after_err, reopened))
}

/// Asserts the failed DDL left `element` out of the catalog, live and on disk.
async fn assert_no_trace<F, Fut>(element: Element, ddl: F) -> Result<()>
where
    F: FnOnce(Uni) -> Fut,
    Fut: std::future::Future<Output = (Uni, Result<()>)>,
{
    let (live, reopened) = probe(element, ddl).await?;
    assert!(!live, "a failed DDL left its element in the live catalog");
    assert!(
        !reopened,
        "a failed DDL's element was persisted by a later commit"
    );
    Ok(())
}

async fn run(db: Uni, query: &'static str) -> (Uni, Result<()>) {
    let r = db
        .session()
        .run(query)
        .await
        .map(|_| ())
        .map_err(Into::into);
    (db, r)
}

/// `uni.schema.createLabel` with an index lacking a property.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_failed_create_label_not_persisted_by_later_commit() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| {
        run(
            db,
            r#"CALL uni.schema.createLabel('Ghost', {
                "properties": { "a": { "type": "STRING" } },
                "indexes": [ { "type": "BTREE" } ]
            })"#,
        )
    })
    .await
}

/// `uni.schema.createLabel` with an unsupported index type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_create_label_bad_index_type() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| {
        run(
            db,
            r#"CALL uni.schema.createLabel('Ghost', {
                "properties": { "a": { "type": "STRING" } },
                "indexes": [ { "type": "NOPE", "property": "a" } ]
            })"#,
        )
    })
    .await
}

/// `uni.schema.createLabel` with a reserved property name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_create_label_reserved_property_name() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| {
        run(
            db,
            r#"CALL uni.schema.createLabel('Ghost', {
                "properties": { "_vid": { "type": "STRING" } }
            })"#,
        )
    })
    .await
}

/// `uni.schema.createLabel` with an unsupported constraint type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_create_label_bad_constraint() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| {
        run(
            db,
            r#"CALL uni.schema.createLabel('Ghost', {
                "properties": { "a": { "type": "STRING" } },
                "constraints": [ { "type": "NOPE", "properties": ["a"] } ]
            })"#,
        )
    })
    .await
}

/// `uni.schema.createEdgeType` with an unsupported constraint type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_create_edge_type_bad_constraint() -> Result<()> {
    assert_no_trace(Element::EdgeType("GHOST_E"), |db| {
        run(
            db,
            r#"CALL uni.schema.createEdgeType('GHOST_E', ['Probe'], ['Probe'], {
                "properties": { "w": { "type": "INT" } },
                "constraints": [ { "type": "NOPE", "properties": ["w"] } ]
            })"#,
        )
    })
    .await
}

/// Cypher `CREATE LABEL ... UNIQUE` whose implied constraint the label's
/// existing (schemaless) rows break.
///
/// This probe used a constraint *name* clash to make the DDL fail. A clash no
/// longer fails: an unnamed constraint whose derived name another rule holds
/// gets the name plus a digest of its rule. The refusal now comes from the
/// rows the constraint is checked against, and must leave no label either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_cypher_create_label_constraint_clash() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| async move {
        let s = db.session();
        let pre = async {
            let tx = s.tx().await?;
            tx.execute("CREATE (:Ghost {x: 'dup'}), (:Ghost {x: 'dup'})")
                .await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(e) = pre {
            return (db, Err(anyhow::anyhow!("setup failed unexpectedly: {e}")));
        }
        let r = async {
            let tx = s.tx().await?;
            tx.execute("CREATE LABEL Ghost (x STRING UNIQUE)").await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        drop(s);
        (db, r)
    })
    .await
}

/// `SchemaBuilder::apply`: a new label, then an edge type re-declared with
/// different endpoints. The edge type refusal comes after the label is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_schema_builder_edge_conflict_after_label() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| async move {
        let setup = db
            .schema()
            .edge_type("E", &["Probe"], &["Probe"])
            .apply()
            .await;
        if let Err(e) = setup {
            return (db, Err(anyhow::anyhow!("setup failed unexpectedly: {e}")));
        }
        let r = db
            .schema()
            .label("Ghost")
            .property_nullable("a", DataType::String)
            .done()
            .edge_type("E", &["Ghost"], &["Ghost"])
            .apply()
            .await
            .map_err(Into::into);
        (db, r)
    })
    .await
}

/// `SchemaBuilder::apply`: a new label, then a property re-declared with a
/// conflicting type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_schema_builder_property_conflict_after_label() -> Result<()> {
    assert_no_trace(Element::Label("Ghost"), |db| async move {
        let r = db
            .schema()
            .label("Ghost")
            .property_nullable("a", DataType::String)
            .done()
            .label("Probe")
            .property("n", DataType::String)
            .apply()
            .await
            .map_err(Into::into);
        (db, r)
    })
    .await
}

/// A schemaless edge type interned by a transaction that rolls back.
///
/// The name is interned into the shared registry on the per-row write path,
/// and the next commit's save used to persist it. A name is now provisional
/// until an edge of its type is committed (`SchemalessEdgeTypeRegistry`), and
/// a provisional name is neither listed nor saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_rolled_back_schemaless_edge_type_not_persisted() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let live_after_rollback;
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        let s = db.session();
        let tx = s.tx().await?;
        tx.execute("CREATE (:Probe {n: 10})-[:ORPHAN_T]->(:Probe {n: 11})")
            .await?;
        tx.rollback();
        live_after_rollback = db
            .schema_manager()
            .schemaless_edge_type_names()
            .contains(&"ORPHAN_T".to_string());
        create(&s, 1).await?;
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let reopened = db
        .schema_manager()
        .schemaless_edge_type_names()
        .contains(&"ORPHAN_T".to_string());
    db.shutdown().await?;
    eprintln!(
        "[issue_366_catalog] ORPHAN_T interned: live_after_rollback={live_after_rollback} \
         after_reopen={reopened}"
    );
    assert!(
        !live_after_rollback,
        "a rolled-back transaction left its schemaless edge type in the live registry"
    );
    assert!(
        !reopened,
        "a rolled-back transaction's schemaless edge type was persisted by a later commit"
    );
    Ok(())
}

/// Two transactions write the same new schemaless edge type; the first to
/// intern it rolls back, the other commits. Both resolved one id, so the
/// rollback must not take the name from under the committer: its edge keeps
/// its type live and after a reopen, and the name is saved. (Deleting a
/// rolled-back transaction's names would orphan exactly this edge.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_shared_schemaless_edge_type_survives_other_tx_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let count = |db: &Uni| {
        let s = db.session();
        async move {
            let r = s
                .query("MATCH (:Probe)-[r:SHARED_T]->(:Probe) RETURN count(r) AS c, collect(type(r)) AS t")
                .await?;
            let c: i64 = r.rows()[0].get("c")?;
            let t: Vec<String> = r.rows()[0].get("t")?;
            anyhow::Ok((c, t))
        }
    };
    let live;
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        let s1 = db.session();
        let s2 = db.session();
        let rolled = s1.tx().await?;
        rolled
            .execute("CREATE (:Probe {n: 1})-[:SHARED_T]->(:Probe {n: 2})")
            .await?;
        let kept = s2.tx().await?;
        kept.execute("CREATE (:Probe {n: 3})-[:SHARED_T]->(:Probe {n: 4})")
            .await?;
        rolled.rollback();
        kept.commit().await?;
        ensure!(
            db.schema_manager()
                .schemaless_edge_type_names()
                .contains(&"SHARED_T".to_string()),
            "the committed transaction's schemaless edge type must be listed"
        );
        live = count(&db).await?;
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let reopened = count(&db).await?;
    let listed = db
        .schema_manager()
        .schemaless_edge_type_names()
        .contains(&"SHARED_T".to_string());
    db.shutdown().await?;
    let want = (1, vec!["SHARED_T".to_string()]);
    assert_eq!(live, want, "live: the committed edge and its type");
    assert_eq!(
        reopened, want,
        "after reopen: the committed edge and its type"
    );
    assert!(listed, "after reopen: the name must have been saved");
    Ok(())
}

/// Cypher DDL on a forked session must not reach primary's catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_cypher_ddl_on_fork_stays_off_primary() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let fork_result;
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        let fork = db.session().fork("f").await?;
        fork_result = async {
            let tx = fork.tx().await?;
            tx.execute("CREATE LABEL ForkOnly (a STRING)").await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        eprintln!(
            "[issue_366_catalog] fork DDL: {:?}",
            fork_result.as_ref().err()
        );
        let primary_live = db.label_exists("ForkOnly").await?;
        assert!(!primary_live, "fork DDL reached primary's live catalog");
        drop(fork);
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let on_primary = db.label_exists("ForkOnly").await?;
    db.shutdown().await?;
    assert!(
        !on_primary,
        "fork DDL was saved into primary's catalog file"
    );
    Ok(())
}

/// Cypher `CREATE INDEX` on a forked session must not reach primary's
/// catalog file either. Index DDL records its definition through the index
/// manager, not `SchemaManager::transact`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_cypher_index_ddl_on_fork_stays_off_primary() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let has_index = |db: &Uni| {
        db.schema_manager()
            .schema()
            .indexes
            .iter()
            .any(|i| i.name() == "fork_only_idx")
    };
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        create(&db.session(), 1).await?;
        let fork = db.session().fork("f").await?;
        let r = async {
            let tx = fork.tx().await?;
            tx.execute("CREATE INDEX fork_only_idx FOR (p:Probe) ON (p.n)")
                .await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        eprintln!("[issue_366_catalog] fork index DDL: {:?}", r.as_ref().err());
        assert!(
            !has_index(&db),
            "fork index DDL reached primary's live catalog"
        );
        drop(fork);
        create(&db.session(), 2).await?;
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let on_primary = has_index(&db);
    db.shutdown().await?;
    eprintln!("[issue_366_catalog] fork index on primary after reopen: {on_primary}");
    assert!(
        !on_primary,
        "fork index DDL was saved into primary's catalog file"
    );
    Ok(())
}

/// `(uid, k, v)` of every `B` vertex, by `uid`.
async fn b_rows(db: &Uni) -> Result<Vec<(Option<i64>, Option<i64>, Option<i64>)>> {
    let r = db
        .session()
        .query("MATCH (n:B) RETURN n.uid AS uid, n.k AS k, n.v AS v ORDER BY uid")
        .await?;
    let int = |v: Option<&uni_db::Value>| match v {
        Some(uni_db::Value::Int(i)) => Some(*i),
        _ => None,
    };
    Ok(r.rows()
        .iter()
        .map(|row| {
            (
                int(row.value("uid")),
                int(row.value("k")),
                int(row.value("v")),
            )
        })
        .collect())
}

/// A refused `createLabel` must leave no storage effect either. Schemaless
/// `B` rows are flushed, a `createLabel('B')` with an index lacking a property
/// is refused, and after a reopen `B` is declared another way. The refused
/// call used to have backfilled `B`'s table before failing, so the rows then
/// read back with every property NULL (found by the fault-model driver).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_catalog_refused_create_label_leaves_no_storage_residue() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    {
        let db = open(&path).await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:B {uid: 1, k: 0, v: 1})").await?;
        tx.commit().await?;
        db.flush().await?;
        let r = db
            .session()
            .run(
                r#"CALL uni.schema.createLabel('B', {
                    properties: {k: {type: 'INT64'}, v: {type: 'INT64'}, uid: {type: 'INT64'}},
                    indexes: [{type: 'BTREE'}]
                })"#,
            )
            .await;
        ensure!(
            r.is_err(),
            "createLabel with an index lacking a property must fail"
        );
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    db.schema()
        .label("B")
        .property_nullable("p1", DataType::Int64)
        .apply()
        .await?;
    let rows = b_rows(&db).await?;
    db.shutdown().await?;
    eprintln!("[issue_366_catalog] B rows after refused createLabel: {rows:?}");
    assert_eq!(rows, vec![(Some(1), Some(0), Some(1))]);
    Ok(())
}

/// The catalog save fails: the DDL is `Err`, and its change must not stay
/// live for a later commit to persist.
#[cfg(feature = "failpoints")]
mod save_failure_resilience {
    use super::*;

    const CRASH_ENTRY: &str =
        "bugs::issue_366_catalog_draft::save_failure_resilience::add_property_crash_child";

    /// Child: schemaless `B` rows, then a `SchemaBuilder` declaration of
    /// `B.p2` that aborts in the catalog save.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "child-process entry point; driven by run_child"]
    async fn add_property_crash_child() {
        let Some((scenario, path)) = crate::crash_harness::child_env() else {
            return;
        };
        let db = open(&path).await.expect("open");
        if scenario == "declared_crash_in_save" {
            // A declared, flushed label gains `p2 INT64`: storage is widened,
            // then the catalog save aborts.
            db.schema()
                .label("Probe")
                .property("n", DataType::Int64)
                .apply()
                .await
                .expect("declare Probe");
            create(&db.session(), 1).await.expect("create");
            db.flush().await.expect("flush");
            crate::crash_harness::abort_at(SEAM);
            let _ = db
                .schema()
                .label("Probe")
                .property_nullable("p2", DataType::Int64)
                .apply()
                .await;
            panic!("the declaration never reached the catalog save");
        }
        if scenario != "crash_in_save" {
            crate::crash_harness::unknown_scenario(CRASH_ENTRY, &scenario);
        }
        let tx = db.session().tx().await.expect("tx");
        tx.execute("CREATE (:B {uid: 1, k: 0, v: 44})")
            .await
            .expect("create");
        tx.commit().await.expect("commit");
        crate::crash_harness::abort_at(SEAM);
        let _ = db
            .schema()
            .label("B")
            .property_nullable("p2", DataType::Int64)
            .apply()
            .await;
        panic!("the declaration never reached the catalog save");
    }

    /// A crash in the catalog save of a declaration, then a valid
    /// `createLabel` after the reopen: the label must read. It failed with
    /// "expected Int64 but found LargeBinary" (found by the fault-model
    /// driver): the backfill had built `B`'s table before the catalog was
    /// saved, and the later declaration read that orphan table.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_crash_in_declaration_save_then_declare_reads() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        std::fs::create_dir_all(&path)?;
        crate::crash_harness::run_child_async(CRASH_ENTRY, "crash_in_save", &path).await;
        let db = open(&path).await?;
        db.session()
            .run(
                r#"CALL uni.schema.createLabel('B', {
                    properties: {k: {type: 'INT64'}, v: {type: 'INT64'}, uid: {type: 'INT64'}}
                })"#,
            )
            .await?;
        let rows = b_rows(&db).await?;
        db.shutdown().await?;
        eprintln!("[issue_366_catalog] B rows after crash and declaration: {rows:?}");
        assert_eq!(rows, vec![(Some(1), Some(0), Some(44))]);
        Ok(())
    }

    const SEAM: &str = "schema::save::before-put";

    async fn failing_save(db: Uni, ddl: &'static str) -> (Uni, Result<()>) {
        fail::cfg(SEAM, "1*return").expect("arm seam");
        let r = async {
            let tx = db.session().tx().await?;
            tx.execute(ddl).await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        fail::remove(SEAM);
        (db, r)
    }

    /// A crash between widening a declared label's storage for `p2 INT64`
    /// and the catalog save leaves a column the catalog does not name. A later
    /// declaration of `p2` with another type must either be refused or work;
    /// it must not leave the label unreadable.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_crash_after_widen_then_redeclare_other_type() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        std::fs::create_dir_all(&path)?;
        crate::crash_harness::run_child_async(CRASH_ENTRY, "declared_crash_in_save", &path).await;
        let db = open(&path).await?;
        ensure!(
            db.schema_manager()
                .schema()
                .properties
                .get("Probe")
                .is_none_or(|p| !p.contains_key("p2")),
            "the crashed declaration reached the catalog"
        );
        let redeclare = db
            .schema()
            .label("Probe")
            .property_nullable("p2", DataType::String)
            .apply()
            .await;
        eprintln!(
            "[issue_366_catalog] re-declare p2 STRING: {:?}",
            redeclare.as_ref().err()
        );
        if redeclare.is_ok() {
            let tx = db.session().tx().await?;
            tx.execute("CREATE (:Probe {n: 2, p2: 'x'})").await?;
            tx.commit().await?;
            db.flush().await?;
        }
        let r = db
            .session()
            .query("MATCH (p:Probe) RETURN p.n AS n, p.p2 AS p2 ORDER BY n")
            .await;
        eprintln!(
            "[issue_366_catalog] read after re-declare: {:?}",
            r.as_ref().map(|r| r.rows().len())
        );
        let r = r?;
        db.shutdown().await?;
        ensure!(!r.rows().is_empty(), "Probe rows vanished");
        Ok(())
    }

    /// `CREATE INDEX` whose catalog save fails, on an empty label (nothing
    /// to build) and on a flushed one (the artifact is built first). Found by
    /// the fault model (seeds 0xc0ffee52, 0xc0ffee54): the index manager
    /// added the index to the live catalog, then saved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_create_index_save_fails() -> Result<()> {
        for flushed in [false, true] {
            assert_no_trace(Element::Index("ghost_idx"), |db| async move {
                if flushed {
                    let r = async {
                        create(&db.session(), 7).await?;
                        db.flush().await?;
                        Ok::<_, anyhow::Error>(())
                    }
                    .await;
                    if let Err(e) = r {
                        return (db, Err(e.context("setup")));
                    }
                }
                fail::cfg(SEAM, "1*return").expect("arm seam");
                let r = db
                    .session()
                    .run("CREATE INDEX ghost_idx FOR (n:Probe) ON (n.n)")
                    .await
                    .map(|_| ())
                    .map_err(Into::into);
                fail::remove(SEAM);
                (db, r)
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_cypher_create_label_save_fails() -> Result<()> {
        assert_no_trace(Element::Label("Ghost"), |db| {
            failing_save(db, "CREATE LABEL Ghost (a STRING)")
        })
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_cypher_create_edge_type_save_fails() -> Result<()> {
        assert_no_trace(Element::EdgeType("GHOST_E"), |db| {
            failing_save(db, "CREATE EDGE TYPE GHOST_E FROM Probe TO Probe")
        })
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn issue_366_catalog_schema_builder_save_fails() -> Result<()> {
        assert_no_trace(Element::Label("Ghost"), |db| async move {
            fail::cfg(SEAM, "1*return").expect("arm seam");
            let r = db
                .schema()
                .label("Ghost")
                .property_nullable("a", DataType::String)
                .apply()
                .await
                .map_err(Into::into);
            fail::remove(SEAM);
            (db, r)
        })
        .await
    }
}
