// Rust guideline compliant
//! Case matters for labels and relationship types, on every route.
//!
//! Some lookups ignored case and some did not: `MATCH (n:paper)` read the
//! declared `Paper` and hid the vertices labelled `paper`, while
//! `-[:knows]->` did not read `KNOWS`; under `strict_schema` a `knows` was
//! written as `KNOWS`. With both spellings declared, `:paper` read either.

use uni_db::api::fork_diff::PromotePattern;
use uni_db::{DataType, Session, Uni, UniConfig, Value};

/// `Paper` and `KNOWS` are declared, and only they have data.
async fn store(strict_schema: bool) -> anyhow::Result<Uni> {
    let db = Uni::temporary()
        .config(UniConfig {
            strict_schema,
            ..UniConfig::default()
        })
        .build()
        .await?;
    db.schema()
        .label("Paper")
        .property_nullable("id", DataType::Int64)
        .property_nullable("t", DataType::String)
        .property_nullable("v", DataType::Vector { dimensions: 2 })
        .done()
        .edge_type("KNOWS", &["Paper"], &["Paper"])
        .property_nullable("w", DataType::Int64)
        .done()
        .apply()
        .await?;
    db.session()
        .run(
            "CREATE (:Paper {id: 1, t: 'a', v: [1.0, 0.0]})-[:KNOWS {w: 1}]->\
             (:Paper {id: 2, t: 'b', v: [0.0, 1.0]})",
        )
        .await?;
    Ok(db)
}

/// The rows of `statement`, each as text, sorted; or its error.
async fn answer(session: &Session, statement: &str) -> String {
    match session.query(statement).await {
        Ok(result) => {
            let mut rows: Vec<String> = result
                .rows()
                .iter()
                .map(|row| format!("{:?}", row.values()))
                .collect();
            rows.sort();
            rows.join(" ")
        }
        Err(error) => format!("error: {error}"),
    }
}

/// Runs each statement and compares what it answers.
async fn check(session: &Session, cases: &[(&str, &str)], at: &str, wrong: &mut Vec<String>) {
    for (statement, expected) in cases {
        let got = answer(session, statement).await;
        if got != *expected {
            wrong.push(format!("{at}: {statement}: {got}, expected {expected}"));
        }
    }
}

fn done(wrong: &[String]) {
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

const ZERO: &str = "[Int(0)]";
const ONE: &str = "[Int(1)]";
const TWO: &str = "[Int(2)]";

/// Reads that name `paper` or `knows` and must find nothing of `Paper` or
/// `KNOWS`, in every place a pattern can name them.
const READS: &[(&str, &str)] = &[
    ("MATCH (n:Paper) RETURN count(n) AS c", TWO),
    ("MATCH (n:paper) RETURN count(n) AS c", ZERO),
    ("MATCH (n:PAPER) RETURN count(n) AS c", ZERO),
    ("MATCH (n:paper {id: 1}) RETURN count(n) AS c", ZERO),
    ("MATCH (n:paper) WHERE n.id = 1 RETURN count(n) AS c", ZERO),
    ("MATCH (n) WHERE n:paper RETURN count(n) AS c", ZERO),
    ("MATCH (n:Paper) WHERE n:paper RETURN count(n) AS c", ZERO),
    ("MATCH (n:Paper:paper) RETURN count(n) AS c", ZERO),
    ("MATCH (n:paper:Paper) RETURN count(n) AS c", ZERO),
    ("MATCH (n:paper|Paper) RETURN count(n) AS c", TWO),
    ("MATCH (n:paper|PAPER) RETURN count(n) AS c", ZERO),
    (
        "MATCH (n:Paper) RETURN count(CASE WHEN n:paper THEN 1 END) AS c",
        ZERO,
    ),
    (
        "MATCH (:Paper)-[r:knows]->(:Paper) RETURN count(r) AS c",
        ZERO,
    ),
    ("MATCH ()-[r:knows]->() RETURN count(r) AS c", ZERO),
    ("MATCH ()-[r:KNOWS]->() RETURN count(r) AS c", ONE),
    ("MATCH ()-[r:knows|KNOWS]->() RETURN count(r) AS c", ONE),
    (
        "MATCH ()-[r]->() WHERE type(r) = 'knows' RETURN count(r) AS c",
        ZERO,
    ),
    (
        "MATCH (:Paper)-[r:KNOWS]->(:paper) RETURN count(r) AS c",
        ZERO,
    ),
    (
        "MATCH (:paper)-[r:KNOWS]->(:Paper) RETURN count(r) AS c",
        ZERO,
    ),
    ("MATCH ()-[r:KNOWS]->(x:paper) RETURN count(r) AS c", ZERO),
    (
        "MATCH (a:Paper)-[:KNOWS*1..2]->(x:paper) RETURN count(x) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper)-[:knows*1..2]->(x) RETURN count(x) AS c",
        ZERO,
    ),
    (
        "MATCH (a:paper)-[:KNOWS*0..2]->(x) RETURN count(x) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper {id: 1}), (b:Paper {id: 2}) \
         MATCH p = shortestPath((a)-[:knows*]->(b)) RETURN count(p) AS c",
        ZERO,
    ),
    (
        "MATCH p = shortestPath((a:Paper {id: 1})-[:KNOWS*]->(b:paper {id: 2})) \
         RETURN count(p) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper) WHERE EXISTS { (a)-[:knows]->() } RETURN count(a) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper) WHERE EXISTS { (a)-[:KNOWS]->(:paper) } RETURN count(a) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper {id: 1}) RETURN COUNT { (a)-[:knows]->() } AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper {id: 1}) RETURN size([(a)-[:knows]->(b) | b.id]) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper {id: 1}) RETURN size([(a)-[:KNOWS]->(b:paper) | b.id]) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper {id: 1}) RETURN size([(a)-[:KNOWS]->(b:Paper) | b.id]) AS c",
        ONE,
    ),
    (
        "MATCH (a:Paper) OPTIONAL MATCH (a)-[r:knows]->() RETURN count(r) AS c",
        ZERO,
    ),
    (
        "MATCH (a:Paper) OPTIONAL MATCH (b:paper {id: a.id}) RETURN count(b) AS c",
        ZERO,
    ),
    (
        "CALL { MATCH (n:paper) RETURN n } RETURN count(n) AS c",
        ZERO,
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_finds_only_the_spelling_it_names() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for strict in [false, true] {
        let db = store(strict).await?;
        let session = db.session();
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            let at = format!("strict {strict}, flushed {flushed}");
            check(&session, READS, &at, &mut wrong).await;
            let tx = session.tx().await?;
            let found = tx.query("MATCH (n:paper) RETURN n").await?;
            if !found.rows().is_empty() {
                wrong.push(format!("{at}: in a transaction"));
            }
            tx.rollback();
        }
    }
    done(&wrong);
    Ok(())
}

/// Each spelling is a name of its own, declared or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_spellings_hold_their_own_rows() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for declared in [false, true] {
        let db = store(false).await?;
        if declared {
            db.schema()
                .label("paper")
                .property_nullable("id", DataType::Int64)
                .done()
                .edge_type("knows", &[], &[])
                .property_nullable("w", DataType::Int64)
                .done()
                .apply()
                .await?;
        }
        let session = db.session();
        session
            .run("CREATE (:paper {id: 7})-[:knows {w: 7}]->(:PAPER {id: 8})")
            .await?;
        for state in ["buffered", "flushed", "compacted"] {
            match state {
                "flushed" => db.flush().await?,
                "compacted" => {
                    db.compaction().compact("Paper").await?;
                }
                _ => {}
            }
            check(
                &session,
                &[
                    ("MATCH (n:Paper) RETURN n.id", "[Int(1)] [Int(2)]"),
                    ("MATCH (n:paper) RETURN n.id", "[Int(7)]"),
                    ("MATCH (n:PAPER) RETURN n.id", "[Int(8)]"),
                    (
                        "MATCH (n:paper {id: 7}) RETURN labels(n)",
                        "[List([String(\"paper\")])]",
                    ),
                    (
                        "MATCH ()-[r:KNOWS]->() RETURN r.w, type(r)",
                        "[Int(1), String(\"KNOWS\")]",
                    ),
                    (
                        "MATCH ()-[r:knows]->() RETURN r.w, type(r)",
                        "[Int(7), String(\"knows\")]",
                    ),
                    ("MATCH (:paper)-[r]->(x) RETURN x.id", "[Int(8)]"),
                    ("MATCH (:paper)-[:knows]->(x:PAPER) RETURN x.id", "[Int(8)]"),
                    ("MATCH (:paper)-[:knows]->(x:Paper) RETURN x.id", ""),
                ],
                &format!("declared {declared}, {state}"),
                &mut wrong,
            )
            .await;
        }
    }
    done(&wrong);
    Ok(())
}

/// A write stores the name as written and matches only what bears it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_uses_the_name_as_written() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    let papers = "MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c";
    let types = "MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS c";
    let both = |upper: &str, n: i64, lower: &str, m: i64| {
        format!("[String({upper:?}), Int({n})] [String({lower:?}), Int({m})]")
    };
    for flushed in [false, true] {
        for (statement, read, expected) in [
            (
                "CREATE (:paper {id: 1})",
                papers,
                both("Paper", 2, "paper", 1),
            ),
            (
                "MERGE (:paper {id: 1})",
                papers,
                both("Paper", 2, "paper", 1),
            ),
            (
                "MERGE (n:paper {id: 1}) SET n.t = 'x'",
                papers,
                both("Paper", 2, "paper", 1),
            ),
            (
                "UNWIND [1, 2] AS i MERGE (:paper {id: i})",
                papers,
                both("Paper", 2, "paper", 2),
            ),
            (
                "MATCH (a:Paper {id: 1}), (b:Paper {id: 2}) MERGE (a)-[:knows]->(b)",
                types,
                both("KNOWS", 1, "knows", 1),
            ),
            (
                "MATCH (a:Paper {id: 1}), (b:Paper {id: 2}) CREATE (a)-[:knows]->(b)",
                types,
                both("KNOWS", 1, "knows", 1),
            ),
            (
                "MATCH (a:Paper {id: 1}) MERGE (a)-[:KNOWS]->(:paper {id: 2})",
                papers,
                "[String(\"Paper\"), Int(2)]".to_owned(),
            ),
            (
                "MATCH (n:Paper {id: 1}) REMOVE n:paper",
                papers,
                "[String(\"Paper\"), Int(2)]".to_owned(),
            ),
            (
                "MATCH (n:paper) DETACH DELETE n",
                papers,
                "[String(\"Paper\"), Int(2)]".to_owned(),
            ),
            (
                "MATCH ()-[r:knows]->() DELETE r",
                types,
                "[String(\"KNOWS\"), Int(1)]".to_owned(),
            ),
        ] {
            let db = store(false).await?;
            if flushed {
                db.flush().await?;
            }
            let session = db.session();
            // Declared endpoints refuse a `paper` at the end of a `KNOWS`.
            let refused = statement.contains("[:KNOWS]->(:paper");
            match session.run(statement).await {
                Ok(_) if refused => wrong.push(format!("accepted: {statement}")),
                Err(error) if !refused => wrong.push(format!("{statement}: {error}")),
                _ => {}
            }
            let got = answer(&session, read).await;
            if got != expected {
                wrong.push(format!(
                    "flushed {flushed}: {statement}: {got}, expected {expected}"
                ));
            }
        }
        let db = store(false).await?;
        if flushed {
            db.flush().await?;
        }
        let session = db.session();
        session.run("MATCH (n:Paper {id: 1}) SET n:paper").await?;
        check(
            &session,
            &[
                ("MATCH (n:paper) RETURN n.id", ONE),
                ("MATCH (n:Paper:paper) RETURN n.id", ONE),
                ("MATCH (n:Paper) RETURN count(n)", TWO),
            ],
            &format!("SET a second spelling, flushed {flushed}"),
            &mut wrong,
        )
        .await;
    }
    done(&wrong);
    Ok(())
}

/// Whether `result` refuses with an error that names the known spelling.
fn refused<T, E: std::fmt::Display>(
    what: &str,
    result: Result<T, E>,
    known: &str,
    wrong: &mut Vec<String>,
) {
    match result {
        Ok(_) => wrong.push(format!("accepted: {what}")),
        Err(error)
            if error
                .to_string()
                .contains(&format!("did you mean `{known}`?")) => {}
        Err(error) => wrong.push(format!("{what}: no hint: {error}")),
    }
}

/// Where an undeclared name is an error, one in another case is too, and the
/// error names the declared one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_names_the_declared_spelling() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    let db = store(true).await?;
    let session = db.session();
    for (statement, known) in [
        ("CREATE (:paper {id: 3})", "Paper"),
        ("MERGE (:paper {id: 1})", "Paper"),
        (
            "MATCH (a:Paper {id: 1}), (b:Paper {id: 2}) CREATE (a)-[:knows]->(b)",
            "KNOWS",
        ),
        (
            "MATCH (a:Paper {id: 1}), (b:Paper {id: 2}) MERGE (a)-[:knows]->(b)",
            "KNOWS",
        ),
        ("MERGE (:Paper {id: 1})-[:knows]->(:Paper {id: 2})", "KNOWS"),
    ] {
        refused(statement, session.run(statement).await, known, &mut wrong);
    }
    let db = store(false).await?;
    let session = db.session();
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("out.csv");
    let copy = format!("COPY paper TO '{}'", crate::paths::slashed(&file));
    for (statement, known) in [
        ("CREATE INDEX i FOR (n:paper) ON (n.id)", "Paper"),
        (
            "CREATE FULLTEXT INDEX i FOR (n:paper) ON EACH [n.t]",
            "Paper",
        ),
        ("CREATE VECTOR INDEX i FOR (n:paper) ON (n.v)", "Paper"),
        (
            "CREATE CONSTRAINT c ON (n:paper) ASSERT n.id IS UNIQUE",
            "Paper",
        ),
        (
            "CREATE CONSTRAINT c ON ()-[r:knows]-() ASSERT r.w IS UNIQUE",
            "KNOWS",
        ),
        ("DROP LABEL paper", "Paper"),
        ("DROP EDGE TYPE knows", "KNOWS"),
        (copy.as_str(), "Paper"),
        (
            "CALL uni.schema.createIndex('paper', 'id', {type: 'BTREE'})",
            "Paper",
        ),
        (
            "CALL uni.schema.createConstraint('paper', 'UNIQUE', ['id'])",
            "Paper",
        ),
        (
            "CALL uni.algo.wcc(['paper'], ['KNOWS']) YIELD nodeId RETURN nodeId",
            "Paper",
        ),
        (
            "CALL uni.algo.wcc(['Paper'], ['knows']) YIELD nodeId RETURN nodeId",
            "KNOWS",
        ),
        (
            "CALL uni.algo.wcc({nodeLabels: ['paper'], edgeTypes: ['KNOWS']}, {}) \
             YIELD nodeId RETURN nodeId",
            "Paper",
        ),
    ] {
        refused(statement, session.run(statement).await, known, &mut wrong);
    }
    let tx = session.tx().await?;
    let row = || uni_common::Properties::from([("id".to_owned(), Value::Int(9))]);
    refused(
        "bulk_insert_vertices",
        tx.bulk_insert_vertices("paper", vec![row()]).await,
        "Paper",
        &mut wrong,
    );
    let ends = tx.bulk_insert_vertices("Paper", vec![row(), row()]).await?;
    refused(
        "bulk_insert_edges",
        tx.bulk_insert_edges("knows", vec![(ends[0], ends[1], Default::default())])
            .await,
        "KNOWS",
        &mut wrong,
    );
    let mut bulk = tx.bulk_writer().build()?;
    refused(
        "BulkWriter::insert_vertices",
        bulk.insert_vertices("paper", vec![row()]).await,
        "Paper",
        &mut wrong,
    );
    drop(bulk);
    tx.rollback();
    refused(
        "compact",
        db.compaction().compact("paper").await,
        "Paper",
        &mut wrong,
    );
    let schema = db.schema().current();
    if schema.labels.len() != 1 || schema.edge_types.len() != 1 || !schema.indexes.is_empty() {
        wrong.push(format!("the catalog changed: {schema:?}"));
    }
    done(&wrong);
    Ok(())
}

/// A read of an unknown name that differs from a known one only in case is
/// answered, with a warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_warns_of_another_spelling() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    let db = store(false).await?;
    let session = db.session();
    session.run("CREATE (:Free)-[:Loose]->(:Free)").await?;
    for (statement, hints) in [
        ("MATCH (n:paper) RETURN n", &["Paper"][..]),
        ("MATCH (n) WHERE n:paper RETURN n", &["Paper"]),
        ("MATCH (n:paper|Paper) RETURN n", &["Paper"]),
        ("MATCH (:Paper)-[r:knows]->() RETURN r", &["KNOWS"]),
        ("MATCH (:Paper)-[r:KNOWS]->(:paper) RETURN r", &["Paper"]),
        (
            "MATCH (:paper)-[r:knows*1..2]->() RETURN r",
            &["KNOWS", "Paper"],
        ),
        ("MATCH ()-[r:loose]->() RETURN r", &["Loose"]),
        (
            "MATCH (a:Paper) WHERE EXISTS { (a)-[:knows]->() } RETURN a",
            &["KNOWS"],
        ),
        ("CALL { MATCH (n:paper) RETURN n } RETURN n", &["Paper"]),
        ("MATCH (n:Paper) RETURN n", &[]),
        ("MATCH (n:Nothing)-[:NOR]->(:Here) RETURN n", &[]),
        (
            "CALL uni.vector.query('paper', 'v', [1.0, 0.0], 5) YIELD vid RETURN vid",
            &["Paper"],
        ),
        (
            "UNWIND ['paper'] AS l CALL uni.fts.query(l, 't', 'a', 5) YIELD vid RETURN vid",
            &["Paper"],
        ),
        // An undeclared label is not in the catalog, so nothing is known.
        ("MATCH (n:free) RETURN n", &[]),
    ] {
        // Twice: the second time the plan comes from the cache.
        for _ in 0..2 {
            let result = session.query(statement).await?;
            let mut said: Vec<String> = result
                .warnings()
                .iter()
                .map(ToString::to_string)
                .filter_map(|w| {
                    Some(
                        w.split_once("did you mean `")?
                            .1
                            .split_once('`')?
                            .0
                            .to_owned(),
                    )
                })
                .collect();
            said.sort();
            if said != hints {
                wrong.push(format!("{statement}: {:?}", result.warnings()));
            }
        }
    }
    done(&wrong);
    Ok(())
}

/// Triggers, stored projections, forks and promotion name labels too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_routes_take_the_name_as_written() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    let db = store(false).await?;
    let session = db.session();
    session
        .run(
            "CALL uni.plugin.declareTrigger('t.seen', 'CREATE ON :paper', 'CREATE (:Seen)') \
             YIELD registered RETURN registered",
        )
        .await?;
    let seen = "MATCH (n:Seen) RETURN count(n) AS c";
    session.run("CREATE (:Paper {id: 3})").await?;
    db.flush().await?;
    let of_paper = answer(&session, seen).await;
    session.run("CREATE (:paper {id: 4})").await?;
    let mut of_both = String::new();
    for _ in 0..100 {
        of_both = answer(&session, seen).await;
        if of_both != of_paper {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    if (of_paper.as_str(), of_both.as_str()) != (ZERO, ONE) {
        wrong.push(format!("trigger on :paper: {of_paper}, then {of_both}"));
    }

    let fork = session.fork("f").await?;
    let forked = [
        ("MATCH (n:paper) RETURN n.id", "[Int(4)]"),
        ("MATCH (n:Paper) RETURN n.id", "[Int(1)] [Int(2)] [Int(3)]"),
        ("MATCH ()-[r:knows]->() RETURN count(r)", ZERO),
    ];
    check(&fork, &forked, "fork", &mut wrong).await;
    fork.run("CREATE (:Paper {id: 5}), (:paper {id: 6})")
        .await?;
    db.promote_from_fork("f", &[PromotePattern::label("paper")])
        .await?;
    check(
        &session,
        &[
            ("MATCH (n:paper) RETURN n.id", "[Int(4)] [Int(6)]"),
            ("MATCH (n:Paper) RETURN n.id", "[Int(1)] [Int(2)] [Int(3)]"),
        ],
        "promoted :paper",
        &mut wrong,
    )
    .await;

    for (program, expected) in [
        (
            "CREATE RULE r AS MATCH (a:paper) YIELD KEY a\nQUERY r RETURN a.id AS id",
            2,
        ),
        (
            "CREATE RULE r AS MATCH (a:Paper) YIELD KEY a\nQUERY r RETURN a.id AS id",
            3,
        ),
        (
            "CREATE RULE r AS MATCH (a:Paper)-[:knows]->(b:Paper) YIELD KEY a, KEY b\n\
             QUERY r RETURN a.id AS id",
            0,
        ),
    ] {
        let result = session.locy(program).await?;
        let got = result.rows().map_or(0, Vec::len);
        if got != expected {
            wrong.push(format!("{program}: {got} rows, expected {expected}"));
        }
    }
    done(&wrong);
    Ok(())
}

/// Every directory under `root`.
fn directories(root: &std::path::Path) -> anyhow::Result<Vec<std::path::PathBuf>> {
    let mut found = Vec::new();
    let mut open = vec![root.to_path_buf()];
    while let Some(dir) = open.pop() {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                open.push(entry.path());
                found.push(entry.path());
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Fails if two directories are one where the file system ignores case.
///
/// This one may well tell them apart, so the names are compared in one case.
fn assert_apart(root: &std::path::Path) -> anyhow::Result<()> {
    let mut seen = std::collections::HashMap::new();
    for dir in directories(root)? {
        let folded = dir.to_string_lossy().to_lowercase();
        if let Some(other) = seen.insert(folded, dir.clone()) {
            anyhow::bail!("{} and {}", other.display(), dir.display());
        }
    }
    Ok(())
}

/// The directories of tables under `root`, by table.
fn tables(root: &std::path::Path) -> anyhow::Result<Vec<(String, std::path::PathBuf)>> {
    let mut tables = Vec::new();
    for dir in directories(root)? {
        let name = dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        if let Some(file) = name.strip_suffix(".lance")
            && file != "index"
        {
            let table = uni_store::backend::table_names::table_of_file(file).into_owned();
            tables.push((table, dir));
        }
    }
    tables.sort();
    Ok(tables)
}

const LABELS: [&str; 3] = ["paper", "Paper", "PAPER"];
const TYPES: [&str; 3] = ["knows", "KNOWS", "Knows"];

/// Declares `label` with an inverted index on each of two properties.
async fn declare_indexed(db: &Uni, label: &str) -> anyhow::Result<()> {
    let list = DataType::List(Box::new(DataType::String));
    let mut schema = db
        .schema()
        .label(label)
        .property_nullable("id", DataType::Int64);
    for property in ["tags", "Tags"] {
        schema = schema.property_nullable(property, list.clone()).index(
            property,
            uni_db::api::schema::IndexType::Inverted(
                uni_common::core::schema::InvertedIndexConfig {
                    name: format!("inv_{label}_{property}"),
                    label: label.to_owned(),
                    property: property.to_owned(),
                    normalize: true,
                    max_terms_per_doc: 100,
                    metadata: Default::default(),
                },
            ),
        );
    }
    schema.apply().await?;
    Ok(())
}

/// Each label has the vertex `i` of its place in `LABELS`, and `extra` more.
async fn check_labels(session: &Session, extra: i64, at: &str, wrong: &mut Vec<String>) {
    for (i, label) in LABELS.iter().enumerate() {
        let all = format!("[Int({})]", 1 + extra);
        let one = format!("[Int({i})]");
        let statements = [
            (format!("MATCH (n:{label}) RETURN count(n) AS c"), &all),
            (
                format!(
                    "MATCH (n:{label}) WHERE ANY(t IN n.tags WHERE t IN ['{label}']) RETURN n.id"
                ),
                &one,
            ),
            (
                format!(
                    "MATCH (n:{label}) WHERE ANY(t IN n.Tags WHERE t IN ['x{label}']) RETURN n.id"
                ),
                &one,
            ),
        ];
        let cases: Vec<(&str, &str)> = statements
            .iter()
            .map(|(statement, expected)| (statement.as_str(), expected.as_str()))
            .collect();
        check(session, &cases, at, wrong).await;
    }
    for (i, name) in TYPES.iter().enumerate() {
        let statement = format!("MATCH ()-[r:{name}]->() RETURN r.i AS i");
        let expected = format!("[Int({i})]");
        check(
            session,
            &[(statement.as_str(), expected.as_str())],
            at,
            wrong,
        )
        .await;
    }
}

/// `Paper` and `paper` have files of their own also where a file system
/// ignores case, whichever came first and whoever looks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_that_differ_in_case_never_share_a_file() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let uri = root.display().to_string();
    let mut wrong = Vec::new();
    for (i, (label, name)) in LABELS.iter().zip(TYPES).enumerate() {
        // Each comes to a store that has the ones before.
        let db = Uni::open(&uri).build().await?;
        declare_indexed(&db, label).await?;
        db.session()
            .run(&format!(
                "CREATE (:{label} {{id: {i}, tags: ['{label}'], Tags: ['x{label}']}})\
                 -[:{name} {{i: {i}}}]->(:Other)"
            ))
            .await?;
        db.flush().await?;
        db.shutdown().await?;
        assert_apart(root)?;
    }
    let before = tables(root)?;

    let db = Uni::open(&uri).build().await?;
    check_labels(&db.session(), 0, "reopened", &mut wrong).await;
    let reader = Uni::open(&uri).read_only().build().await?;
    check_labels(&reader.session(), 0, "read-only", &mut wrong).await;
    reader.shutdown().await?;

    let fork = db.session().fork("f").await?;
    for label in LABELS {
        fork.run(&format!("CREATE (:{label} {{id: 9}})")).await?;
    }
    // Known to the fork alone.
    fork.run("CREATE (:Other)-[:kNOWS {i: 8}]->(:Other)")
        .await?;
    fork.run("CREATE (:Other)-[:kNOWs {i: 9}]->(:Other)")
        .await?;
    fork.flush().await?;
    check_labels(&fork, 1, "fork", &mut wrong).await;
    let own = [
        ("MATCH ()-[r:kNOWS]->() RETURN r.i AS i", "[Int(8)]"),
        ("MATCH ()-[r:kNOWs]->() RETURN r.i AS i", "[Int(9)]"),
    ];
    check(&fork, &own, "fork", &mut wrong).await;
    drop(fork);
    check_labels(&db.session(), 0, "beside the fork", &mut wrong).await;
    db.shutdown().await?;
    assert_apart(root)?;

    let after = tables(root)?;
    for table in &before {
        assert!(after.contains(table), "{table:?} moved");
    }
    let mut names: Vec<&String> = after.iter().map(|(table, _)| table).collect();
    names.dedup();
    assert_eq!(names.len(), after.len(), "a table has two files: {after:?}");
    done(&wrong);
    Ok(())
}

/// Stores of earlier releases have files named like their tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_table_keeps_its_file_beside_another_spelling() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let uri = root.display().to_string();
    let db = Uni::open(&uri).build().await?;
    declare_indexed(&db, "paper").await?;
    db.session()
        .run("CREATE (:paper {id: 1})-[:knows {i: 1}]->(:paper {id: 2})")
        .await?;
    db.flush().await?;
    db.shutdown().await?;
    let mut old = Vec::new();
    for (table, path) in tables(root)? {
        let plain = path.with_file_name(format!("{table}.lance"));
        std::fs::rename(path, &plain)?;
        old.push((table, plain));
    }
    assert!(old.iter().any(|(table, _)| table == "vertices_paper"));
    assert!(old.iter().any(|(table, _)| table == "deltas_knows_fwd"));

    let mut wrong = Vec::new();
    for round in 0..3 {
        let db = Uni::open(&uri).build().await?;
        let session = db.session();
        if round == 1 {
            declare_indexed(&db, "Paper").await?;
            session
                .run("CREATE (:Paper {id: 3})-[:KNOWS {i: 3}]->(:Paper {id: 4})")
                .await?;
            db.flush().await?;
        }
        let new = if round == 0 { ZERO } else { TWO };
        let cases = [
            ("MATCH (n:paper) RETURN count(n) AS c", TWO),
            ("MATCH (n:Paper) RETURN count(n) AS c", new),
            ("MATCH ()-[r:knows]->() RETURN r.i AS i", ONE),
        ];
        check(&session, &cases, &format!("round {round}"), &mut wrong).await;
        db.shutdown().await?;
        assert_apart(root)?;
        let now = tables(root)?;
        for table in &old {
            assert!(now.contains(table), "round {round}: {table:?} moved");
        }
    }
    done(&wrong);
    Ok(())
}
