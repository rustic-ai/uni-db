// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A relabeled vertex is read under its new labels, with its properties,
//! before and after a flush and after a reopen.
//!
//! Two reads disagreed with the relabel:
//! - Before the flush, `MATCH (n:New)` found a flushed vertex relabeled to
//!   `New` with every property NULL: L0 held its new labels but no
//!   properties, and the flushed ones were not read.
//! - After the flush, `MATCH (n:Old)` on an undeclared `Old` still found the
//!   vertex: the scan filtered rows on the label before picking each
//!   vertex's latest row, so the older row, which carried `Old`, matched.
//!
//! A relabel together with a property write, in one statement or in two
//! transactions of one flush window, left the vertex's row live in the table
//! of the declared label it had left. The flush worked out the left labels only
//! for vertices without a property row. A statement on the old label then
//! changed or deleted the living vertex.
//!
//! The expected answers are those of openCypher 9, "REMOVE", "Remove a label
//! from a node", and of the TCK feature `Remove2`: the node no longer has it.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(relabel_reads)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::api::schema::{IndexType, ScalarType, VectorAlgo, VectorIndexCfg, VectorMetric};
use uni_db::{DataType, Session, Uni, UniConfig, Value};

/// Which of the two labels the schema declares.
#[derive(Clone, Copy, Debug)]
struct Decl {
    old: bool,
    new: bool,
}

const ALL: [Decl; 4] = [
    Decl {
        old: false,
        new: false,
    },
    Decl {
        old: true,
        new: false,
    },
    Decl {
        old: false,
        new: true,
    },
    Decl {
        old: true,
        new: true,
    },
];

fn config() -> UniConfig {
    UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    }
}

async fn open(uri: &str) -> Result<Uni> {
    Ok(Uni::open(uri).config(config()).build().await?)
}

async fn declare(db: &Uni, decl: Decl) -> Result<()> {
    for (label, declared) in [("Old", decl.old), ("New", decl.new)] {
        if declared {
            db.schema()
                .label(label)
                .property("id", DataType::Int)
                .property_nullable("body", DataType::String)
                .property_nullable("at", DataType::DateTime)
                .property_nullable("v", DataType::Int)
                .apply()
                .await?;
        }
    }
    Ok(())
}

async fn run(db: &Uni, stmt: &str) -> Result<()> {
    run_in(&db.session(), stmt).await
}

async fn run_in(session: &Session, stmt: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

async fn rows(db: &Uni, query: &str) -> Result<Vec<Vec<Value>>> {
    rows_in(&db.session(), query).await
}

async fn rows_in(session: &Session, query: &str) -> Result<Vec<Vec<Value>>> {
    Ok(session
        .query(query)
        .await?
        .rows()
        .iter()
        .map(|r| r.values().to_vec())
        .collect())
}

fn sorted_labels(v: &Value) -> Vec<String> {
    let Value::List(items) = v else {
        panic!("labels: {v:?}")
    };
    let mut out: Vec<String> = items
        .iter()
        .map(|l| match l {
            Value::String(s) => s.clone(),
            other => panic!("label: {other:?}"),
        })
        .collect();
    out.sort();
    out
}

/// Records a mismatch instead of stopping, so one run shows every failing read.
macro_rules! expect_eq {
    ($errs:expr, $got:expr, $want:expr, $($ctx:tt)+) => {{
        let (got, want) = (&$got, &$want);
        if got != want {
            $errs.push(format!("{}: got {:?}, want {:?}", format!($($ctx)+), got, want));
        }
    }};
}

const AT: &str = "datetime('2024-01-02T03:04:05Z')";

/// Every read of vertex 1 agrees with `labels`, and it keeps its properties
/// and their types.
async fn check(db: &Uni, labels: &[&str], stage: &str, errs: &mut Vec<String>) -> Result<()> {
    let want: Vec<String> = labels.iter().map(|s| s.to_string()).collect();
    let at = rows(db, &format!("RETURN {AT}")).await?.remove(0).remove(0);
    let row = vec![Value::Int(1), Value::String("kept".to_string()), at.clone()];
    let vid = rows(db, "MATCH (n) WHERE n.id = 1 RETURN id(n)").await?;
    for label in ["Old", "New"] {
        let found = rows(
            db,
            &format!("MATCH (n:{label}) WHERE n.id = 1 RETURN n.id, n.body, n.at"),
        )
        .await?;
        let expect = if labels.contains(&label) {
            vec![row.clone()]
        } else {
            Vec::new()
        };
        expect_eq!(errs, found, expect, "{stage}: MATCH (n:{label})");
        if let Some(Value::Int(v)) = vid.first().and_then(|r| r.first()) {
            let by_id = rows(
                db,
                &format!("MATCH (n:{label}) WHERE id(n) = {v} RETURN n.id, n.body, n.at"),
            )
            .await?;
            expect_eq!(errs, by_id, expect, "{stage}: MATCH (n:{label}) by id");
        } else {
            errs.push(format!("{stage}: id(n): {vid:?}"));
        }
        let all = rows(db, &format!("MATCH (n:{label}) RETURN n.id ORDER BY n.id")).await?;
        let mut expect_all = vec![vec![Value::Int(2)]];
        if labels.contains(&label) {
            expect_all.insert(0, vec![Value::Int(1)]);
        }
        if label == "New" {
            expect_all.retain(|r| r[0] != Value::Int(2));
        }
        expect_eq!(errs, all, expect_all, "{stage}: every :{label}");
    }
    let found = rows(
        db,
        "MATCH (n) WHERE n.id = 1 RETURN labels(n), n.body, n.at",
    )
    .await?;
    if found.len() != 1 {
        errs.push(format!("{stage}: unlabeled match: {found:?}"));
        return Ok(());
    }
    expect_eq!(
        errs,
        sorted_labels(&found[0][0]),
        want,
        "{stage}: labels(n)"
    );
    expect_eq!(
        errs,
        found[0][1],
        Value::String("kept".to_string()),
        "{stage}: n.body"
    );
    expect_eq!(errs, found[0][2], at, "{stage}: n.at");
    Ok(())
}

/// Vertex 1 is created as `:Old`, flushed, then relabeled by `stmt`;
/// vertex 2 stays `:Old` throughout.
async fn relabel(
    decl: Decl,
    setup: &[&str],
    stmt: &str,
    labels: &[&str],
    errs: &mut Vec<String>,
) -> Result<()> {
    relabel_in_one_window(decl, setup, &[stmt], labels, errs).await
}

/// As [`relabel`], with a transaction for each of `stmts` and no flush between
/// them.
async fn relabel_in_one_window(
    decl: Decl,
    setup: &[&str],
    stmts: &[&str],
    labels: &[&str],
    errs: &mut Vec<String>,
) -> Result<()> {
    let of = format!("{decl:?} {stmts:?}");
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap().to_string();
    {
        let db = open(&uri).await?;
        declare(&db, decl).await?;
        run(
            &db,
            &format!(
                "CREATE (:Old {{id: 1, body: 'kept', at: {AT}, v: 1}}), \
                 (:Old {{id: 2, body: 'other'}})"
            ),
        )
        .await?;
        db.flush().await?;
        for step in setup {
            run(&db, step).await?;
            db.flush().await?;
        }
        for stmt in stmts {
            run(&db, stmt).await?;
        }
        check(&db, labels, &format!("{of} unflushed"), errs).await?;
        db.flush().await?;
        check(&db, labels, &format!("{of} flushed"), errs).await?;
        db.shutdown().await?;
    }
    let db = open(&uri).await?;
    check(&db, labels, &format!("{of} reopened"), errs).await
}

#[tokio::test]
async fn relabel_reads_after_a_move() -> Result<()> {
    let mut errs = Vec::new();
    for decl in ALL {
        relabel(
            decl,
            &[],
            "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New",
            &["New"],
            &mut errs,
        )
        .await?;
    }
    assert!(
        errs.is_empty(),
        "{} wrong reads:\n{}",
        errs.len(),
        errs.join("\n")
    );
    Ok(())
}

#[tokio::test]
async fn relabel_reads_after_an_added_label() -> Result<()> {
    let mut errs = Vec::new();
    for decl in ALL {
        relabel(
            decl,
            &[],
            "MATCH (n:Old {id: 1}) SET n:New",
            &["New", "Old"],
            &mut errs,
        )
        .await?;
    }
    assert!(
        errs.is_empty(),
        "{} wrong reads:\n{}",
        errs.len(),
        errs.join("\n")
    );
    Ok(())
}

/// A label removed in one flush window and added back in the next.
#[tokio::test]
async fn relabel_reads_after_a_label_comes_back() -> Result<()> {
    let mut errs = Vec::new();
    for decl in ALL {
        relabel(
            decl,
            &[
                "MATCH (n:Old {id: 1}) SET n:New",
                "MATCH (n:Old {id: 1}) REMOVE n:New",
            ],
            "MATCH (n:Old {id: 1}) SET n:New",
            &["New", "Old"],
            &mut errs,
        )
        .await?;
    }
    assert!(
        errs.is_empty(),
        "{} wrong reads:\n{}",
        errs.len(),
        errs.join("\n")
    );
    Ok(())
}

/// `Old` declared, and so with a table of its own; `New` declared or not.
const OLD_DECLARED: [Decl; 2] = [
    Decl {
        old: true,
        new: false,
    },
    Decl {
        old: true,
        new: true,
    },
];

/// Relabels every declaration of [`OLD_DECLARED`] with each case: the
/// transactions of one flush window, and the labels vertex 1 has afterwards.
async fn relabels_with_a_write(cases: &[(&[&str], &[&str])]) -> Result<()> {
    let mut errs = Vec::new();
    for decl in OLD_DECLARED {
        for (stmts, labels) in cases {
            relabel_in_one_window(decl, &[], stmts, labels, &mut errs).await?;
        }
    }
    assert!(
        errs.is_empty(),
        "{} wrong reads:\n{}",
        errs.len(),
        errs.join("\n")
    );
    Ok(())
}

/// The property write is part of the statement that moves the vertex.
#[tokio::test]
async fn relabel_reads_after_a_move_with_a_property_write() -> Result<()> {
    let replaced = format!(
        "MATCH (n:Old {{id: 1}}) REMOVE n:Old SET n:New, \
         n = {{id: 1, body: 'kept', at: {AT}, v: 2}}"
    );
    relabels_with_a_write(&[
        (
            &["MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.v = 2"],
            &["New"],
        ),
        (
            &["MATCH (n:Old {id: 1}) SET n.v = 2 REMOVE n:Old SET n:New"],
            &["New"],
        ),
        (
            &["MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.v = null"],
            &["New"],
        ),
        (
            &["MATCH (n:Old {id: 1}) REMOVE n:Old, n.v SET n:New"],
            &["New"],
        ),
        (
            &["MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n += {v: 2}"],
            &["New"],
        ),
        (&[replaced.as_str()], &["New"]),
        (
            &["MERGE (n:Old {id: 1}) ON MATCH SET n.v = 2 REMOVE n:Old SET n:New"],
            &["New"],
        ),
        // No label takes the place of the one removed.
        (&["MATCH (n:Old {id: 1}) SET n.v = 2 REMOVE n:Old"], &[]),
    ])
    .await
}

/// The property write is another transaction of the same flush window.
#[tokio::test]
async fn relabel_reads_after_a_move_and_a_property_write_apart() -> Result<()> {
    relabels_with_a_write(&[
        (
            &[
                "MATCH (n:Old {id: 1}) SET n.v = 2",
                "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New",
            ],
            &["New"],
        ),
        (
            &[
                "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New",
                "MATCH (n:New {id: 1}) SET n.v = 2",
            ],
            &["New"],
        ),
    ])
    .await
}

/// The label stays or comes back: the vertex keeps its row in the table.
#[tokio::test]
async fn relabel_reads_after_a_property_write_that_keeps_the_label() -> Result<()> {
    relabels_with_a_write(&[
        (
            &["MATCH (n:Old {id: 1}) SET n:New, n.v = 2"],
            &["New", "Old"],
        ),
        (
            &[
                "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.v = 2",
                "MATCH (n:New {id: 1}) REMOVE n:New SET n:Old",
            ],
            &["Old"],
        ),
    ])
    .await
}

/// `id`, labels and `v` of every vertex, in the order of `id` and `v`.
async fn everything(session: &Session) -> Result<Vec<String>> {
    let found = rows_in(
        session,
        "MATCH (n) RETURN n.id, labels(n), n.v ORDER BY n.id, n.v",
    )
    .await?;
    Ok(found
        .iter()
        .map(|r| format!("{:?} {:?} {:?}", r[0], sorted_labels(&r[1]), r[2]))
        .collect())
}

/// One line of [`everything`].
fn vertex(id: i64, label: &str, v: Value) -> String {
    format!("{:?} {:?} {v:?}", Value::Int(id), [label])
}

/// Vertex 1 has moved from `Old` to `New` and has `v = 2`; both flushed.
/// A statement on `Old` finds vertex 2 alone.
#[tokio::test]
async fn relabel_reads_a_statement_on_the_left_label_misses_the_vertex() -> Result<()> {
    let moved = vertex(1, "New", Value::Int(2));
    let other = vertex(2, "Old", Value::Null);
    let created = vertex(1, "Old", Value::Int(5));
    let mut errs = Vec::new();
    for (stmt, want) in [
        (
            "MATCH (n:Old {id: 1}) DETACH DELETE n",
            vec![moved.clone(), other.clone()],
        ),
        (
            "MATCH (n:Old {id: 1}) SET n.v = 99",
            vec![moved.clone(), other.clone()],
        ),
        (
            "MERGE (n:Old {id: 1}) ON CREATE SET n.v = 5",
            // By `v`: 2 before 5.
            vec![moved.clone(), created, other.clone()],
        ),
        // Through the label it has: it is gone, from the left label too.
        ("MATCH (n:New) DETACH DELETE n", vec![other.clone()]),
    ] {
        let dir = tempfile::tempdir()?;
        let uri = dir.path().to_str().unwrap().to_string();
        let db = open(&uri).await?;
        declare(&db, OLD_DECLARED[1]).await?;
        run(&db, "CREATE (:Old {id: 1, v: 1}), (:Old {id: 2})").await?;
        db.flush().await?;
        run(&db, REL_WITH_WRITE).await?;
        db.flush().await?;

        run(&db, stmt).await?;
        expect_eq!(errs, everything(&db.session()).await?, want, "{stmt}");
        db.flush().await?;
        expect_eq!(
            errs,
            everything(&db.session()).await?,
            want,
            "{stmt}, flushed"
        );
        let of_old = want.iter().filter(|line| line.contains("\"Old\"")).count();
        expect_eq!(
            errs,
            rows(&db, "MATCH (n:Old) RETURN n.id").await?.len(),
            of_old,
            "{stmt}, flushed: vertices of :Old"
        );
        db.shutdown().await?;
        let db = open(&uri).await?;
        expect_eq!(
            errs,
            everything(&db.session()).await?,
            want,
            "{stmt}, reopened"
        );
        db.shutdown().await?;
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
    Ok(())
}

const REL_WITH_WRITE: &str = "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.v = 2";

/// The commits of the window are replayed from the log, and flushed then.
#[tokio::test]
async fn relabel_reads_after_a_replayed_move_with_a_property_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap().to_string();
    {
        let db = open(&uri).await?;
        declare(&db, OLD_DECLARED[1]).await?;
        run(&db, "CREATE (:Old {id: 1, v: 1}), (:Old {id: 2})").await?;
        db.flush().await?;
        run(&db, REL_WITH_WRITE).await?;
        // Dropped, not shut down: with a log, that flushes nothing.
        drop(db);
    }
    let db = open(&uri).await?;
    let ids = "MATCH (n:Old) RETURN n.id";
    assert_eq!(rows(&db, ids).await?, [[Value::Int(2)]], "replayed");
    db.flush().await?;
    assert_eq!(rows(&db, ids).await?, [[Value::Int(2)]], "flushed");
    db.shutdown().await?;
    Ok(())
}

/// The same on a fork, over a vertex it inherited. Primary keeps the label.
#[tokio::test]
async fn relabel_reads_after_a_move_with_a_property_write_on_a_fork() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path().to_str().unwrap()).await?;
    declare(&db, OLD_DECLARED[1]).await?;
    run(&db, "CREATE (:Old {id: 1, v: 1}), (:Old {id: 2})").await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    run_in(&fork, REL_WITH_WRITE).await?;
    fork.flush().await?;

    let ids = "MATCH (n:Old) RETURN n.id ORDER BY n.id";
    let both = [[Value::Int(1)], [Value::Int(2)]];
    assert_eq!(rows(&db, ids).await?, both, "primary");
    assert_eq!(rows_in(&fork, ids).await?, [[Value::Int(2)]], "fork");
    Ok(())
}

/// The ids `session` finds of `Old` by each kind of index and by expansion.
async fn found_by_each_route(session: &Session) -> Result<Vec<(&'static str, Vec<i64>)>> {
    let mut out = Vec::new();
    for (route, query) in [
        ("scan", "MATCH (n:Old) RETURN n.id AS id"),
        ("btree, =", "MATCH (n:Old) WHERE n.k = 10 RETURN n.id AS id"),
        (
            "btree, >=",
            "MATCH (n:Old) WHERE n.k >= 10 RETURN n.id AS id",
        ),
        (
            "inverted",
            "MATCH (n:Old) WHERE any(t IN n.tags WHERE t IN ['a']) RETURN n.id AS id",
        ),
        (
            "full-text",
            "CALL uni.fts.query('Old', 'body', 'apple', 10) YIELD node RETURN node.id AS id",
        ),
        (
            "vector",
            "CALL uni.vector.query('Old', 'emb', [1.0, 0.0], 10) YIELD node \
             RETURN node.id AS id",
        ),
        (
            "sparse",
            "CALL uni.sparse.query('Old', 'sp', {indices: [1], values: [1.0]}, 10, \
             null, null, {}) YIELD node RETURN node.id AS id",
        ),
        ("expand", "MATCH (:Hub)-[:R]->(n:Old) RETURN n.id AS id"),
        (
            "expand from it",
            "MATCH (n:Old)<-[:R]-(:Hub) RETURN n.id AS id",
        ),
    ] {
        let result = session.query(query).await?;
        let mut ids = Vec::new();
        for row in result.rows() {
            ids.push(row.get::<i64>("id")?);
        }
        ids.sort_unstable();
        out.push((route, ids));
    }
    Ok(out)
}

/// A vertex that left a label is left out by every index of the label.
#[tokio::test]
async fn relabel_reads_by_every_index_after_a_move() -> Result<()> {
    let mut errs = Vec::new();
    for stmt in [
        // The control: a move alone.
        "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New",
        // Of a property without an index, and of one with it.
        "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.v = 2",
        "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New, n.k = 11",
    ] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path().to_str().unwrap()).await?;
        db.schema()
            .label("Old")
            .property("id", DataType::Int)
            .property_nullable("v", DataType::Int)
            .property_nullable("k", DataType::Int)
            .property_nullable("body", DataType::String)
            .property_nullable("tags", DataType::List(Box::new(DataType::String)))
            .property_nullable("emb", DataType::Vector { dimensions: 2 })
            .property_nullable("sp", DataType::SparseVector { dimensions: 16 })
            .index("k", IndexType::Scalar(ScalarType::BTree))
            .index("body", IndexType::FullText)
            .index(
                "tags",
                IndexType::Inverted(uni_common::core::schema::InvertedIndexConfig {
                    name: "old_tags".to_owned(),
                    label: "Old".to_owned(),
                    property: "tags".to_owned(),
                    normalize: true,
                    max_terms_per_doc: 100,
                    metadata: Default::default(),
                }),
            )
            .index(
                "emb",
                IndexType::Vector(VectorIndexCfg {
                    algorithm: VectorAlgo::Flat,
                    metric: VectorMetric::L2,
                    embedding: None,
                }),
            )
            .index("sp", IndexType::sparse(16))
            .apply()
            .await?;
        let session = db.session();
        let tx = session.tx().await?;
        for id in [1i64, 2] {
            tx.execute_with(&format!(
                "CREATE (:Hub)-[:R]->(:Old {{id: {id}, v: 1, k: 10, body: 'apple', \
                 tags: ['a'], emb: [1.0, 0.0], sp: $sp}})"
            ))
            .param(
                "sp",
                Value::SparseVector {
                    indices: vec![1],
                    values: vec![1.0],
                },
            )
            .run()
            .await?;
        }
        tx.commit().await?;
        db.flush().await?;
        for (route, ids) in found_by_each_route(&session).await? {
            assert_eq!(ids, [1, 2], "premise, before the move: {route}");
        }
        run(&db, stmt).await?;
        db.flush().await?;
        for (route, ids) in found_by_each_route(&session).await? {
            expect_eq!(errs, ids, vec![2i64], "{stmt}: {route}");
        }
        db.shutdown().await?;
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
    Ok(())
}

/// A change of labels alone leaves the time of creation as it was, and a flush
/// changes neither time.
///
/// `created_at(n)` is documented as the time the vertex was created.
#[tokio::test]
async fn relabel_reads_keep_the_times_of_a_vertex() -> Result<()> {
    const TIMES: &str = "MATCH (n {id: 1}) RETURN created_at(n), updated_at(n)";
    for stmt in [
        "MATCH (n:Old {id: 1}) SET n:New",
        "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New",
        // The control: a property is written as well.
        "MATCH (n:Old {id: 1}) SET n:New, n.v = 2",
    ] {
        let dir = tempfile::tempdir()?;
        let uri = dir.path().to_str().unwrap().to_string();
        let db = open(&uri).await?;
        declare(&db, OLD_DECLARED[1]).await?;
        run(&db, "CREATE (:Old {id: 1, v: 1})").await?;
        db.flush().await?;
        let created = rows(&db, TIMES).await?.remove(0);
        assert!(!created[0].is_null(), "premise: created_at of a new vertex");

        run(&db, stmt).await?;
        let unflushed = rows(&db, TIMES).await?.remove(0);
        assert_eq!(unflushed[0], created[0], "{stmt}: created_at, unflushed");
        assert!(!unflushed[1].is_null(), "{stmt}: updated_at, unflushed");
        db.flush().await?;
        assert_eq!(
            rows(&db, TIMES).await?,
            [unflushed.clone()],
            "{stmt}: flushed"
        );
        db.shutdown().await?;
        let db = open(&uri).await?;
        assert_eq!(rows(&db, TIMES).await?, [unflushed], "{stmt}: reopened");
        db.shutdown().await?;
    }
    Ok(())
}
