// Rust guideline compliant
//! A crash between the tables of a flush and its manifest, for long names.
//!
//! The file of a table whose name takes more than 200 bytes holds a part of
//! that name. The next open lists it under its real name only if the catalog
//! or the manifest knows it, and under the name of its file otherwise. Either
//! way, what the crashed flush wrote is undone, the WAL writes it again to the
//! same file, and what a manifest or a fork still names stays readable.

use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniConfig};
use uni_store::backend::StorageBackend;
use uni_store::backend::lance::LanceDbBackend;

use crate::crash_harness;

const CHILD: &str = "bugs::long_names_crash_recovery::long_names_abort_child";

/// A name of a label and a relationship type, and whether both are declared.
fn long_names() -> Vec<(String, bool)> {
    vec![
        ("D".repeat(300), true),
        ("\u{65e5}".repeat(90), true),
        ("u".repeat(300), false),
        ("\u{e9}".repeat(120), false),
    ]
}

/// Relationship types that the fork writes, and later primary, neither of
/// which declares them: a long name and a short one.
fn types_of_both() -> [String; 2] {
    ["b".repeat(300), "SHORT_OF_BOTH".to_owned()]
}

/// A label that only the fork declares.
fn label_of_the_fork() -> String {
    "F".repeat(300)
}

fn quiet() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: 1_000_000,
        read_cut_refresh: Some(Duration::ZERO),
        ..Default::default()
    }
}

async fn open(path: &Path) -> Result<Uni> {
    let uri = path.to_str().unwrap();
    Ok(Uni::open(uri).config(quiet()).build().await?)
}

async fn declare(db: &Uni) -> Result<()> {
    let mut schema = db.schema();
    for (name, _) in long_names().iter().filter(|(_, declared)| *declared) {
        schema = schema
            .label(name)
            .property_nullable("k", DataType::Int64)
            .done()
            .edge_type(name, &[name.as_str()], &[name.as_str()])
            .property_nullable("k", DataType::Int64)
            .done();
    }
    schema.apply().await?;
    Ok(())
}

/// Commits, for each name, a relationship and its two ends, all with `k`.
///
/// With `unsaved`, the commit ends when it is durable and before it saves the
/// types it met in the catalog.
async fn write(session: &Session, k: i64, unsaved: bool) -> Result<()> {
    let tx = session.tx().await?;
    for (name, _) in long_names() {
        tx.execute(&format!(
            "CREATE (:`{name}` {{k: {k}}})-[:`{name}` {{k: {k}}}]->(:`{name}` {{k: {k}}})"
        ))
        .await?;
    }
    commit(tx, unsaved).await
}

/// As [`write()`], for relationships of [`types_of_both`] alone.
async fn write_types_of_both(session: &Session, k: i64, unsaved: bool) -> Result<()> {
    let tx = session.tx().await?;
    for ty in types_of_both() {
        tx.execute(&format!("CREATE (:Tip)-[:`{ty}` {{k: {k}}}]->(:Tip)"))
            .await?;
    }
    commit(tx, unsaved).await
}

async fn commit(tx: uni_db::Transaction, unsaved: bool) -> Result<()> {
    if !unsaved {
        tx.commit().await?;
        return Ok(());
    }
    fail::cfg("commit::abandon-after-commit-point", "1*return").unwrap();
    let ended = tx.commit().await;
    fail::remove("commit::abandon-after-commit-point");
    assert!(ended.is_err(), "premise: the commit does not save the type");
    Ok(())
}

async fn keys(session: &Session, statement: &str) -> Result<Vec<i64>> {
    let result = session.query(statement).await?;
    let rows = result.rows().iter();
    Ok(rows
        .map(|row| row.get::<i64>("k"))
        .collect::<Result<_, _>>()?)
}

async fn check_types_of_both(session: &Session, expected: &[i64], at: &str) -> Result<()> {
    for ty in types_of_both() {
        let of_type = format!("MATCH (:Tip)-[r:`{ty}`]->(:Tip) RETURN r.k AS k ORDER BY k");
        let first: String = ty.chars().take(1).collect();
        assert_eq!(keys(session, &of_type).await?, expected, "{at}: {first}..");
    }
    Ok(())
}

/// Checks that `session` reads what [`write()`] wrote for each of `expected`,
/// once.
async fn check(session: &Session, expected: &[i64], at: &str) -> Result<()> {
    let twice: Vec<i64> = expected.iter().flat_map(|k| [*k, *k]).collect();
    for (name, declared) in long_names() {
        let first: String = name.chars().take(1).collect();
        let at = format!("{at}: {first}.. (declared: {declared})");
        let nodes = format!("MATCH (n:`{name}`) RETURN n.k AS k ORDER BY k");
        assert_eq!(keys(session, &nodes).await?, twice, "{at}: nodes");
        for pattern in [
            format!("(:`{name}`)-[r:`{name}`]->(:`{name}`)"),
            format!("(:`{name}`)<-[r:`{name}`]-(:`{name}`)"),
        ] {
            let edges = format!("MATCH {pattern} RETURN r.k AS k ORDER BY k");
            assert_eq!(keys(session, &edges).await?, expected, "{at}: {pattern}");
        }
    }
    Ok(())
}

/// The number of tables whose file holds a part of their name, and that have
/// rows in their newest version, whatever a manifest names.
async fn cut_tables_with_rows(path: &Path) -> Result<usize> {
    let storage = path.join("storage");
    let backend = LanceDbBackend::connect(storage.to_str().unwrap(), None).await?;
    let mut with_rows = 0;
    for table in backend.table_names().await? {
        // Nothing has told this backend the names, so it lists the files'.
        if table.starts_with('h') && backend.count_rows(&table, None).await? > 0 {
            with_rows += 1;
        }
    }
    Ok(with_rows)
}

fn catalog(path: &Path) -> Result<String> {
    Ok(std::fs::read_to_string(path.join("catalog/schema.json"))?)
}

/// Child entry point of the crash tests; does nothing when run directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "crash-harness child; driven by its parent test"]
async fn long_names_abort_child() -> Result<()> {
    let Some((scenario, path)) = crash_harness::child_env() else {
        return Ok(());
    };
    let db = open(&path).await?;
    let session = db.session();
    match scenario.as_str() {
        "first flush" | "first flush, types unsaved" => {
            declare(&db).await?;
            write(&session, 1, scenario.ends_with("unsaved")).await?;
        }
        "new tables" | "new tables, types unsaved" => {
            session.run("CREATE (:Short)").await?;
            db.flush().await?;
            declare(&db).await?;
            write(&session, 1, scenario.ends_with("unsaved")).await?;
        }
        "stored tables" => {
            declare(&db).await?;
            write(&session, 1, false).await?;
            db.flush().await?;
            write(&session, 2, false).await?;
        }
        // Of a store that has crashed so already.
        "again" => {}
        "beside a fork" => {
            write(&session, 2, false).await?;
            write_types_of_both(&session, 2, true).await?;
        }
        other => crash_harness::unknown_scenario(CHILD, other),
    }
    crash_harness::abort_at("flush::before-manifest");
    db.flush().await?;
    Ok(())
}

/// The rows are in the WAL, and are written again to the file they were in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_manifest_loses_no_row_of_a_long_name() -> Result<()> {
    // Two tables for a declared label and two for each type.
    let written = 2 + 2 * long_names().len();
    for (scenario, expected, published) in [
        ("first flush", &[1][..], 0),
        ("first flush, types unsaved", &[1], 0),
        ("new tables", &[1], 0),
        ("new tables, types unsaved", &[1], 0),
        ("stored tables", &[1, 2], written),
    ] {
        for crashes in 1..=2 {
            let at = format!("{scenario}, {crashes} crashes");
            let dir = tempfile::tempdir()?;
            let path = dir.path();
            crash_harness::run_child_async(CHILD, scenario, path).await;
            if scenario.ends_with("unsaved") {
                let catalog = catalog(path)?;
                assert!(catalog.contains(&"D".repeat(300)), "{at}: premise");
                assert!(!catalog.contains(&"u".repeat(300)), "{at}: premise");
            }
            for _ in 1..crashes {
                crash_harness::run_child_async(CHILD, "again", path).await;
            }
            assert_eq!(cut_tables_with_rows(path).await?, written, "{at}: premise");

            let db = open(path).await?;
            assert_eq!(
                cut_tables_with_rows(path).await?,
                published,
                "{at}: what no manifest names is undone"
            );
            check(&db.session(), expected, &format!("{at}, reopened")).await?;
            db.flush().await?;
            check(&db.session(), expected, &format!("{at}, flushed")).await?;
            let storage = db.storage();
            let manifest = storage.snapshot_manager().load_latest_snapshot().await?;
            let manifest = manifest.expect("flushed");
            for table in manifest.tables.keys() {
                // `h`, 32 digits and `-` begin the name of a file.
                let of_file = table.starts_with('h') && table.find('-') == Some(33);
                assert!(!of_file, "{at}: the manifest names the file {table}");
            }
            db.shutdown().await?;
            assert_eq!(cut_tables_with_rows(path).await?, written, "{at}: flushed");

            let db = open(path).await?;
            check(&db.session(), expected, &format!("{at}, reopened again")).await?;
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A reader opened before the crash, and a fork, read on what they read before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_of_long_names_leaves_a_reader_and_a_fork_their_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let of_fork = label_of_the_fork();
    let fork_nodes = format!("MATCH (n:`{of_fork}`) RETURN count(n) AS k");

    let db = open(path).await?;
    declare(&db).await?;
    write(&db.session(), 1, false).await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    fork.fork_schema().label(&of_fork).apply().await?;
    write(&fork, 10, false).await?;
    write_types_of_both(&fork, 10, false).await?;
    fork.run(&format!("CREATE (:`{of_fork}`)")).await?;
    fork.flush().await?;
    check(&fork, &[1, 10], "fork that wrote").await?;
    check_types_of_both(&fork, &[10], "fork that wrote").await?;
    drop(fork);
    // Its rows do not need the session that wrote them, nor a crash to go.
    let fork = db.session().fork("f").await?;
    check(&fork, &[1, 10], "fork opened again").await?;
    check_types_of_both(&fork, &[10], "fork opened again").await?;
    drop(fork);
    db.shutdown().await?;

    let reader = Uni::open(path.to_str().unwrap())
        .config(quiet())
        .read_only()
        .build()
        .await?;
    check(&reader.session(), &[1], "reader before the crash").await?;
    crash_harness::run_child_async(CHILD, "beside a fork", path).await;
    let saved = catalog(path)?;
    assert!(
        types_of_both().iter().all(|ty| !saved.contains(ty)),
        "premise"
    );
    check(&reader.session(), &[1], "reader after the crash").await?;

    for round in 0..3 {
        let db = open(path).await?;
        if round == 0 {
            // The tables are rolled back or emptied, and nothing is flushed.
            check(&reader.session(), &[1], "reader after the recovery").await?;
        } else {
            check(&reader.session(), &[1, 2], "reader after the flush").await?;
        }
        let at = format!("round {round}");
        check(&db.session(), &[1, 2], &at).await?;
        check_types_of_both(&db.session(), &[2], &at).await?;
        let fork = db.session().fork("f").await?;
        check(&fork, &[1, 10], &format!("fork, {at}")).await?;
        check_types_of_both(&fork, &[10], &format!("fork, {at}")).await?;
        assert_eq!(keys(&fork, &fork_nodes).await?, [1], "fork, {at}");
        drop(fork);
        db.flush().await?;
        db.shutdown().await?;
    }
    reader.shutdown().await?;
    Ok(())
}
