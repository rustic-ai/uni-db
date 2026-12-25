// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A null is null wherever it is stored: `IS NULL` holds and no aggregate
//! counts it.
//!
//! A column declared to hold any value stored a null, and a property never
//! written, as a cell that is not null and holds the *encoding* of null. An
//! undeclared property written as null did the same inside its row's blob. Up
//! to 6.0.0 `n.v IS NULL` was then false after a flush, and `count(n.v)`
//! counted the row. The writer now stores a null cell, and the readers take the
//! old form for one, so an existing store reads correctly without a rewrite.

// Rust guideline compliant

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::process::Command;

use anyhow::{Context as _, Result};
use uni_db::common::config::FileSandboxConfig;
use uni_db::{DataType, Uni, UniConfig, Value};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/nulls_6_0_0.tar.gz"
);

async fn run(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher)
        .await
        .with_context(|| cypher.to_owned())?;
    tx.commit().await?;
    Ok(())
}

/// Creates `v`, commits, then flushes on request, then runs the second half.
const TWO_STEP: &[(&str, &str, bool)] = &[
    ("set-null", "SET n.v = null", false),
    ("set-null-flushed", "SET n.v = null", true),
    ("remove", "REMOVE n.v", false),
    ("remove-flushed", "REMOVE n.v", true),
    ("merge-map", "SET n += {v: null}", false),
    ("merge-map-flushed", "SET n += {v: null}", true),
    ("replace", "SET n = {k: n.k}", false),
    ("replace-flushed", "SET n = {k: n.k}", true),
];

/// How a key's `v` was written, by key: null unless it starts with `is-`.
#[derive(Default)]
struct Written(BTreeSet<String>);

impl Written {
    fn add(&mut self, key: &str) -> String {
        assert!(self.0.insert(key.to_owned()), "duplicate key {key}");
        key.to_owned()
    }

    fn nulls(&self) -> Vec<String> {
        self.pick(false)
    }

    fn values(&self) -> Vec<String> {
        self.pick(true)
    }

    fn pick(&self, value: bool) -> Vec<String> {
        self.0
            .iter()
            .filter(|k| k.starts_with("is-") == value)
            .cloned()
            .collect()
    }
}

/// Queries returning the keys whose `v` is null, over a pattern binding `n`.
const NULL_READS: &[&str] = &[
    "MATCH @ WHERE n.v IS NULL RETURN n.k AS k",
    "MATCH @ WHERE NOT (n.v IS NOT NULL) RETURN n.k AS k",
    "MATCH @ WITH n.k AS k, n.v AS v WHERE v IS NULL RETURN k",
    "MATCH @ WITH n.k AS k, count(n.v) AS c WHERE c = 0 RETURN k",
    "MATCH @ WITH n.k AS k, count(DISTINCT n.v) AS c WHERE c = 0 RETURN k",
    "MATCH @ WITH n.k AS k, size(collect(n.v)) AS c WHERE c = 0 RETURN k",
    "MATCH @ WITH n.k AS k, coalesce(n.v, 'was null') AS v WHERE v = 'was null' RETURN k",
    "MATCH @ WITH n.k AS k, CASE WHEN n.v IS NULL THEN 1 ELSE 0 END AS c WHERE c = 1 RETURN k",
    "MATCH @ WITH n AS m WHERE m.v IS NULL RETURN m.k AS k",
    "MATCH @ WHERE properties(n).v IS NULL RETURN n.k AS k",
    "MATCH @ WHERE NOT 'v' IN keys(n) RETURN n.k AS k",
    "MATCH @ WITH n {.k, .v} AS m WHERE m.v IS NULL RETURN m.k AS k",
    "MATCH @ WITH collect(n) AS ns UNWIND ns AS n WITH n WHERE n.v IS NULL RETURN n.k AS k",
    "MATCH @ WHERE n.k STARTS WITH '' AND n.v IS NULL RETURN DISTINCT n.k AS k",
    "MATCH @ CALL { WITH n RETURN n.v IS NULL AS b } WITH n, b WHERE b RETURN n.k AS k",
];

/// The same for the keys whose `v` holds a value.
const VALUE_READS: &[&str] = &[
    "MATCH @ WHERE n.v IS NOT NULL RETURN n.k AS k",
    "MATCH @ WITH n.k AS k, n.v AS v WHERE v IS NOT NULL RETURN k",
    "MATCH @ WITH n.k AS k, count(n.v) AS c WHERE c = 1 RETURN k",
    "MATCH @ WHERE 'v' IN keys(n) RETURN n.k AS k",
];

/// Every read route over `pattern`, each one's difference on a line of its own.
async fn read(
    db: &Uni,
    stage: &str,
    pattern: &str,
    written: &Written,
    wrong: &mut Vec<String>,
) -> Result<()> {
    let session = db.session();
    let routes = NULL_READS
        .iter()
        .map(|q| (q, written.nulls()))
        .chain(VALUE_READS.iter().map(|q| (q, written.values())));
    for (query, want) in routes {
        let query = query.replace('@', pattern);
        let rows = session.query(&query).await.with_context(|| query.clone())?;
        let mut got: Vec<String> = rows
            .rows()
            .iter()
            .map(|r| r.get::<String>("k"))
            .collect::<Result<_, _>>()?;
        got.sort();
        if got != want {
            wrong.push(format!("[{stage}] {query}: {got:?}, not {want:?}"));
        }
    }
    let rows = session
        .query(&format!("MATCH {pattern} RETURN count(n.v) AS c"))
        .await?;
    let (got, want) = (rows.rows()[0].get::<i64>("c")?, written.values().len());
    if got != i64::try_from(want)? {
        wrong.push(format!("[{stage}] count over {pattern}: {got}, not {want}"));
    }
    Ok(())
}

/// A copy of an open database's directory: the image a crash would leave.
async fn crash_image(from: &Path, to: &Path) -> Result<()> {
    let copied = Command::new("cp").arg("-r").arg(from).arg(to).status()?;
    anyhow::ensure!(copied.success(), "cp: {copied}");
    Ok(())
}

fn finish(wrong: &[String]) {
    assert!(
        wrong.is_empty(),
        "{} reads are wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

async fn declare(db: &Uni) -> Result<()> {
    db.schema()
        .label("Any")
        .property_nullable("k", DataType::String)
        .property_nullable("v", DataType::CypherValue)
        .done()
        .label("Undeclared")
        .property_nullable("k", DataType::String)
        .done()
        .label("End")
        .done()
        .edge_type("TO_ANY", &["End"], &["End"])
        .property_nullable("k", DataType::String)
        .property_nullable("v", DataType::CypherValue)
        .done()
        .edge_type("TO_UNDECLARED", &["End"], &["End"])
        .property_nullable("k", DataType::String)
        .apply()
        .await?;
    run(db, "CREATE (:End {e: 1}), (:End {e: 2})").await
}

/// Writes one element per route: `create` and `matching` take a property map at `@`.
async fn write_cypher(db: &Uni, create: &str, matching: &str, written: &mut Written) -> Result<()> {
    let mut one = async |key: &str, props: &str| -> Result<()> {
        let props = props.replace('$', &format!("'{key}'"));
        run(db, &create.replace('@', &props)).await?;
        written.add(key);
        Ok(())
    };
    one("absent", "{k: $}").await?;
    one("null", "{k: $, v: null}").await?;
    one("null-expression", "{k: $, v: head([])}").await?;
    one("is-one", "{k: $, v: 1}").await?;
    one("is-text", "{k: $, v: 'null'}").await?;
    one("is-list", "{k: $, v: [1, null]}").await?;
    one("is-false", "{k: $, v: false}").await?;
    for (key, change, flush) in TWO_STEP {
        one(key, "{k: $, v: 1}").await?;
        if *flush {
            db.flush().await?;
        }
        let find = matching.replace('@', &format!("{{k: '{key}'}}"));
        run(db, &format!("MATCH {find} {change}")).await?;
    }
    Ok(())
}

fn rows(keys: &[(&str, Option<Value>)]) -> Vec<HashMap<String, Value>> {
    keys.iter()
        .map(|(k, v)| {
            let mut row = HashMap::from([("k".to_owned(), Value::String((*k).to_owned()))]);
            if let Some(v) = v {
                row.insert("v".to_owned(), v.clone());
            }
            row
        })
        .collect()
}

/// Every write route, every read route, before and after everything that
/// rewrites or replays storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_route_to_storage_keeps_a_null() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let sandbox = || UniConfig {
        file_sandbox: FileSandboxConfig::sandboxed(vec![dir.path().to_path_buf()]),
        // The test says when to flush.
        auto_flush_interval: None,
        ..UniConfig::default()
    };
    let db = Uni::open(path.to_string_lossy())
        .config(sandbox())
        .build()
        .await?;
    declare(&db).await?;

    let between = |t: &str| {
        (
            format!("MATCH (a:End {{e: 1}}), (b:End {{e: 2}}) CREATE (a)-[:{t} @]->(b)"),
            format!("()-[n:{t} @]->()"),
        )
    };
    let mut patterns: Vec<(String, Written)> = Vec::new();
    for label in ["Any", "Undeclared", "Schemaless"] {
        let mut written = Written::default();
        write_cypher(
            &db,
            &format!("CREATE (:{label} @)"),
            &format!("(n:{label} @)"),
            &mut written,
        )
        .await?;
        if label != "Schemaless" {
            let tx = db.session().tx().await?;
            let batch = [
                ("insert-absent", None),
                ("insert-null", Some(Value::Null)),
                ("is-insert", Some(Value::Int(1))),
            ];
            tx.bulk_insert_vertices(label, rows(&batch)).await?;
            tx.commit().await?;
            written.0.extend(batch.map(|(k, _)| k.to_owned()));

            let tx = db.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let batch = [
                ("bulk-absent", None),
                ("bulk-null", Some(Value::Null)),
                ("is-bulk", Some(Value::Int(1))),
            ];
            bulk.insert_vertices(label, rows(&batch)).await?;
            bulk.commit().await?;
            drop(tx);
            written.0.extend(batch.map(|(k, _)| k.to_owned()));

            let file = dir.path().join(format!("{label}.csv"));
            std::fs::write(&file, "k,v\ncopy-null,\nis-copy,1\n")?;
            run(&db, &format!("COPY {label} FROM '{}'", file.display())).await?;
            written
                .0
                .extend(["copy-null", "is-copy"].map(str::to_owned));
        }
        patterns.push((format!("(n:{label})"), written));
    }
    for t in ["TO_ANY", "TO_UNDECLARED", "TO_SCHEMALESS"] {
        let (create, matching) = between(t);
        let mut written = Written::default();
        write_cypher(&db, &create, &matching, &mut written).await?;
        patterns.push((format!("()-[n:{t}]->()"), written));
    }

    let mut wrong = Vec::new();
    let mut on_fork = Vec::new();
    let mut check = async |db: &Uni, stage: &str| -> Result<()> {
        for (pattern, written) in &patterns {
            read(db, stage, pattern, written, &mut wrong).await?;
        }
        Ok(())
    };
    check(&db, "partly flushed").await?;

    let image = dir.path().join("image");
    crash_image(&path, &image).await?;
    let replayed = Uni::open(image.to_string_lossy()).build().await?;
    check(&replayed, "replayed from the log").await?;
    replayed.flush().await?;
    check(&replayed, "replayed, then flushed").await?;
    replayed.shutdown().await?;

    db.flush().await?;
    check(&db, "flushed").await?;
    let snapshot = db.create_snapshot("s").await?;

    {
        let fork = db.session().fork("f").await?;
        for (label, (_, written)) in ["Any", "Undeclared", "Schemaless"].iter().zip(&patterns) {
            let tx = fork.tx().await?;
            tx.execute(&format!(
                "CREATE (:{label} {{k: 'fork', v: null}}), (:{label} {{k: 'is-fork', v: 1}})"
            ))
            .await?;
            tx.commit().await?;
            fork.flush().await?;
            let rows = fork
                .query(&format!(
                    "MATCH (n:{label}) WHERE n.v IS NULL RETURN count(*) AS c, count(n.v) AS v"
                ))
                .await?;
            let row = &rows.rows()[0];
            let (got, values) = (row.get::<i64>("c")?, row.get::<i64>("v")?);
            let want = i64::try_from(written.nulls().len())? + 1;
            if (got, values) != (want, 0) {
                on_fork.push(format!(
                    "[on a fork] {label}: {got} nulls, not {want}, {values} values among them"
                ));
            }
        }
    }
    // A restore is refused while a fork exists.
    db.drop_fork("f").await?;

    for label in ["Any", "Undeclared"] {
        db.compaction().compact(label).await?;
    }
    check(&db, "compacted").await?;

    run(&db, "MATCH (n:Any) SET n.v = 5").await?;
    db.flush().await?;
    db.restore_snapshot(&snapshot).await?;
    check(&db, "restored").await?;
    db.shutdown().await?;
    let db = Uni::open(path.to_string_lossy()).build().await?;
    check(&db, "reopened").await?;
    drop(check);
    wrong.extend(on_fork);
    finish(&wrong);
    Ok(())
}

/// A null inside a list or a map is null at every depth, flushed or not.
#[tokio::test]
async fn a_nested_null_is_null() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property_nullable("any", DataType::CypherValue)
        .property_nullable("list", DataType::List(Box::new(DataType::CypherValue)))
        .property_nullable(
            "map",
            DataType::Map(Box::new(DataType::String), Box::new(DataType::CypherValue)),
        )
        .apply()
        .await?;
    run(
        &db,
        "CREATE (:N {any: {a: null, l: [null, 1]}, list: [null, 1], map: {a: null, b: 1}})",
    )
    .await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (expression, want) in [
            ("n.any.a IS NULL", true),
            ("n.any.l[0] IS NULL", true),
            ("n.any.l[1] IS NULL", false),
            ("n.list[0] IS NULL", true),
            ("n.list[1] IS NULL", false),
            ("n.map.a IS NULL", true),
            ("n.map.b IS NULL", false),
            ("size([x IN n.list WHERE x IS NULL]) = 1", true),
            ("size([x IN n.any.l WHERE x IS NOT NULL]) = 1", true),
        ] {
            let rows = db
                .session()
                .query(&format!("MATCH (n:N) RETURN {expression} AS b"))
                .await?;
            assert_eq!(
                rows.rows()[0].get::<bool>("b")?,
                want,
                "{expression}, flushed={flushed}"
            );
        }
        let rows = db
            .session()
            .query("MATCH (n:N) UNWIND n.list AS x RETURN count(x) AS c")
            .await?;
        assert_eq!(rows.rows()[0].get::<i64>("c")?, 1, "flushed={flushed}");
    }
    Ok(())
}

/// A store 6.0.0 wrote reads correctly as it is, and after each rewrite.
///
/// It holds the keys `absent`, `null`, `set` and `removed` (written, flushed,
/// then set to null or removed, and flushed), `one` and `text` as `(:L)`, `(:S)`
/// and `[:E]`, plus `(:L)` and `(:S)` keyed `late` in the write-ahead log only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nulls_of_6_0_0_are_null() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let unpacked = Command::new("tar")
        .args(["-xzf", FIXTURE, "-C"])
        .arg(dir.path())
        .status()?;
    anyhow::ensure!(unpacked.success(), "tar: {unpacked}");
    let path = dir.path().join("store6");

    // Keyed by the names the fixture has; `is-` is this file's own marking.
    let keys = |late: bool| {
        let mut nulls = vec!["absent", "null", "removed", "set"];
        if late {
            nulls.insert(1, "late");
        }
        nulls
    };
    let mut wrong = Vec::new();
    let mut on_fork = Vec::new();
    let mut check = async |db: &Uni, stage: &str| -> Result<()> {
        for (pattern, late) in [("(n:L)", true), ("(n:S)", true), ("()-[n:E]->()", false)] {
            for (reads, want) in [(NULL_READS, keys(late)), (VALUE_READS, vec!["one", "text"])] {
                for query in reads {
                    let query = query.replace('@', pattern);
                    let rows = db.session().query(&query).await?;
                    let mut got: Vec<String> = rows
                        .rows()
                        .iter()
                        .map(|r| r.get::<String>("k"))
                        .collect::<Result<_, _>>()?;
                    got.sort();
                    if got != want {
                        wrong.push(format!("[{stage}] {query}: {got:?}, not {want:?}"));
                    }
                }
            }
        }
        let rows = db
            .session()
            .query("MATCH (n:L) WHERE n.l[1] IS NULL AND n.l[0] = 1 RETURN count(*) AS c")
            .await?;
        assert_eq!(rows.rows()[0].get::<i64>("c")?, 1, "[{stage}] nested");
        Ok(())
    };

    let db = Uni::open(path.to_string_lossy())
        .read_only()
        .build()
        .await?;
    check(&db, "as it is, read-only").await?;
    db.shutdown().await?;
    let db = Uni::open(path.to_string_lossy()).build().await?;
    check(&db, "opened").await?;
    db.flush().await?;
    check(&db, "flushed").await?;
    {
        let fork = db.session().fork("f").await?;
        let rows = fork
            .query("MATCH (n:L) WHERE n.v IS NULL RETURN count(*) AS c")
            .await?;
        let nulls = rows.rows()[0].get::<i64>("c")?;
        if nulls != 5 {
            on_fork.push(format!("[on a fork] {nulls} nulls, not 5"));
        }
    }
    db.compaction().compact("L").await?;
    check(&db, "compacted").await?;
    db.shutdown().await?;
    let db = Uni::open(path.to_string_lossy()).build().await?;
    check(&db, "reopened").await?;
    drop(check);
    wrong.extend(on_fork);
    finish(&wrong);
    Ok(())
}
