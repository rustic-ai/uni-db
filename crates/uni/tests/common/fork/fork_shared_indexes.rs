// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! No write on a fork changes what a search on primary finds.
//!
//! The postings of the inverted and the sparse index are one dataset for the
//! whole store, without branches. Every write route of a fork wrote them from
//! the fork's rows: primary no longer found the vertices the fork had changed
//! or deleted, nor those it had added itself since the fork point.
//!
//! Each route runs against each kind of index. The indexes that do have
//! branches (full-text, vector, scalar) are the control, as is the plain scan.
//! The expected ids are those the test wrote.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};
use uni_common::core::schema::InvertedIndexConfig;
use uni_db::api::schema::{IndexType, ScalarType, VectorAlgo, VectorIndexCfg, VectorMetric};
use uni_db::{DataType, Session, Uni, UniConfig, Value};

/// The dimensions of the sparse columns.
const TERMS: usize = 16;

/// Nothing is flushed, compacted or built unless a test asks for it.
pub(super) fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config
}

pub(super) async fn open(path: &Path, config: UniConfig) -> Result<Uni> {
    Ok(Uni::open(path.to_str().context("utf-8 path")?)
        .config(config)
        .build()
        .await?)
}

/// Declares `label` with an index of every kind, the sparse one with and
/// without IDF.
pub(super) async fn declare(db: &Uni, label: &str) -> Result<()> {
    let sparse = |idf| IndexType::Sparse {
        dimensions: TERMS,
        quantize: false,
        embedding: None,
        idf,
    };
    db.schema()
        .label(label)
        .property("id", DataType::Int)
        .property_nullable("k", DataType::Int)
        .property_nullable("body", DataType::String)
        .property_nullable("tags", DataType::List(Box::new(DataType::String)))
        .property_nullable("emb", DataType::Vector { dimensions: 2 })
        .property_nullable("sp", DataType::SparseVector { dimensions: TERMS })
        .property_nullable("sp_idf", DataType::SparseVector { dimensions: TERMS })
        .index("k", IndexType::Scalar(ScalarType::BTree))
        .index("body", IndexType::FullText)
        .index(
            "tags",
            IndexType::Inverted(InvertedIndexConfig {
                name: format!("{label}_tags"),
                label: label.to_owned(),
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
        .index("sp", sparse(false))
        .index("sp_idf", sparse(true))
        .apply()
        .await?;
    Ok(())
}

/// The properties of a vertex every search finds; `weight` is that of its one
/// sparse term.
fn searchable(id: i64, weight: f32) -> HashMap<String, Value> {
    let sparse = || Value::SparseVector {
        indices: vec![1],
        values: vec![weight],
    };
    [
        ("id", Value::Int(id)),
        ("k", Value::Int(10)),
        ("body", Value::String("apple".to_owned())),
        ("tags", Value::List(vec![Value::String("a".to_owned())])),
        ("emb", Value::Vector(vec![1.0, 0.0])),
        ("sp", sparse()),
        ("sp_idf", sparse()),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect()
}

pub(super) async fn create(session: &Session, label: &str, ids: &[i64], weight: f32) -> Result<()> {
    let tx = session.tx().await?;
    for id in ids {
        tx.execute_with(&format!("CREATE (n:{label}) SET n = $props"))
            .param("props", Value::Map(searchable(*id, weight)))
            .run()
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Loads vertices in bulk; `deferred` leaves the indexes to the background.
pub(super) async fn load(
    session: &Session,
    label: &str,
    ids: &[i64],
    weight: f32,
    deferred: bool,
) -> Result<()> {
    let tx = session.tx().await?;
    let mut bulk = tx
        .bulk_writer()
        .defer_scalar_indexes(deferred)
        .defer_vector_indexes(deferred)
        .build()?;
    let rows: Vec<HashMap<String, Value>> = ids.iter().map(|id| searchable(*id, weight)).collect();
    bulk.insert_vertices(label, rows).await?;
    bulk.commit().await?;
    tx.commit().await?;
    Ok(())
}

/// What each kind of search of `label` finds that does not equal `want`; the
/// vector search, which ranks every vertex, must find `all`.
///
/// Each search asks for as many as it must find, so that an entry of a vertex
/// that is not visible shows as one that is missing.
pub(super) async fn wrong(
    session: &Session,
    of: &str,
    label: &str,
    want: &[i64],
    all: &[i64],
) -> Result<Vec<String>> {
    let k = want.len();
    let sparse = |property: &str| {
        format!(
            "CALL uni.sparse.query('{label}', '{property}', {{indices: [1], values: [1.0]}}, \
             {k}, null, null, {{}}) YIELD node RETURN node.id AS id"
        )
    };
    let queries = [
        ("scan", format!("MATCH (n:{label}) RETURN n.id AS id"), all),
        (
            "scalar",
            format!("MATCH (n:{label}) WHERE n.k = 10 RETURN n.id AS id"),
            want,
        ),
        (
            "inverted",
            format!(
                "MATCH (n:{label}) WHERE any(t IN n.tags WHERE t IN ['a']) \
                 RETURN n.id AS id"
            ),
            want,
        ),
        (
            "full-text",
            format!(
                "CALL uni.fts.query('{label}', 'body', 'apple', {k}) YIELD node \
                 RETURN node.id AS id"
            ),
            want,
        ),
        (
            "vector",
            format!(
                "CALL uni.vector.query('{label}', 'emb', [1.0, 0.0], {}) YIELD node \
                 RETURN node.id AS id",
                all.len()
            ),
            all,
        ),
        ("sparse", sparse("sp"), want),
        ("sparse, IDF", sparse("sp_idf"), want),
    ];
    let mut wrong = Vec::new();
    for (kind, query, want) in queries {
        let result = session.query(&query).await?;
        let mut got = Vec::new();
        for row in result.rows() {
            got.push(row.get::<i64>("id")?);
        }
        got.sort_unstable();
        if got != want {
            wrong.push(format!("{of}: {kind}: got {got:?}, want {want:?}"));
        }
    }
    Ok(wrong)
}

/// `id` and score of the seven best by the sparse index with IDF.
async fn idf_scores(session: &Session) -> Result<Vec<String>> {
    let result = session
        .query(
            "CALL uni.sparse.query('P', 'sp_idf', {indices: [1], values: [1.0]}, 7, \
             null, null, {}) YIELD node, score RETURN node.id AS id, score AS score",
        )
        .await?;
    let mut scores = Vec::new();
    for row in result.rows() {
        let (id, score) = (row.get::<i64>("id")?, row.get::<f64>("score")?);
        scores.push(format!("{id}: {score}"));
    }
    scores.sort();
    Ok(scores)
}

/// A way to write on a fork.
#[derive(Debug, Clone, Copy)]
enum Route {
    Statement(&'static str),
    /// Vertices 11 to 20, which outweigh those of primary.
    Create,
    /// The same, loaded in bulk.
    Load,
}

impl Route {
    async fn run(self, fork: &Session) -> Result<()> {
        let ids: Vec<i64> = (11..=20).collect();
        match self {
            Route::Statement(statement) => {
                fork.run(statement).await?;
            }
            Route::Create => create(fork, "P", &ids, 9.0).await?,
            Route::Load => load(fork, "P", &ids, 9.0, false).await?,
        }
        fork.flush().await?;
        Ok(())
    }
}

/// Primary has vertices 1 to 5, two forks are made, primary gets 6 and 7, and
/// one fork writes. Checks primary, that fork and its sibling, then all three
/// again after a reopen. `matching` are the vertices of the fork the searches
/// match, `all` those it has.
async fn check_route(route: Route, matching: &[i64], all: &[i64]) -> Result<Vec<String>> {
    const PRIMARY: [i64; 7] = [1, 2, 3, 4, 5, 6, 7];
    const AT_FORK: [i64; 5] = [1, 2, 3, 4, 5];
    let dir = tempfile::tempdir()?;
    let mut db = open(dir.path(), config()).await?;
    declare(&db, "P").await?;
    db.schema().label("Q").apply().await?;
    create(&db.session(), "P", &AT_FORK, 1.0).await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    drop(db.session().fork("sibling").await?);
    create(&db.session(), "P", &[6, 7], 1.0).await?;
    db.flush().await?;

    let mut wrongs = wrong(&db.session(), "premise", "P", &PRIMARY, &PRIMARY).await?;
    anyhow::ensure!(wrongs.is_empty(), "{}", wrongs.join("\n"));
    let scores = idf_scores(&db.session()).await?;
    route.run(&fork).await?;
    drop(fork);

    for when in ["at once", "reopened"] {
        let of = |view: &str| format!("{route:?}, {when}, {view}");
        let session = db.session();
        wrongs.extend(wrong(&session, &of("primary"), "P", &PRIMARY, &PRIMARY).await?);
        let after = idf_scores(&session).await?;
        if after != scores {
            wrongs.push(format!(
                "{}: IDF scores: got {after:?}, before {scores:?}",
                of("primary")
            ));
        }
        let fork = session.fork("f").await?;
        wrongs.extend(wrong(&fork, &of("fork"), "P", matching, all).await?);
        let sibling = session.fork("sibling").await?;
        wrongs.extend(wrong(&sibling, &of("sibling"), "P", &AT_FORK, &AT_FORK).await?);
        drop((session, fork, sibling));
        if when == "at once" {
            db.shutdown().await?;
            db = open(dir.path(), config()).await?;
        }
    }
    db.shutdown().await?;
    Ok(wrongs)
}

async fn assert_route(route: Route, matching: &[i64], all: &[i64]) -> Result<()> {
    let wrong = check_route(route, matching, all).await?;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_what_a_fork_updated() -> Result<()> {
    assert_route(
        Route::Statement(
            "MATCH (n:P) WHERE n.id IN [1, 2] SET n.k = 20, n.body = 'pear', n.tags = ['b'], \
             n.sp = null, n.sp_idf = null",
        ),
        &[3, 4, 5],
        &[1, 2, 3, 4, 5],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_what_a_fork_deleted() -> Result<()> {
    assert_route(
        Route::Statement("MATCH (n:P) WHERE n.id IN [1, 2, 3, 4] DETACH DELETE n"),
        &[5],
        &[5],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_what_a_fork_relabeled() -> Result<()> {
    assert_route(
        Route::Statement("MATCH (n:P {id: 1}) REMOVE n:P SET n:Q"),
        &[2, 3, 4, 5],
        &[2, 3, 4, 5],
    )
    .await
}

const WITH_TEN: [i64; 15] = [1, 2, 3, 4, 5, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_its_own_after_a_fork_created() -> Result<()> {
    assert_route(Route::Create, &WITH_TEN, &WITH_TEN).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_its_own_after_a_fork_loaded_in_bulk() -> Result<()> {
    assert_route(Route::Load, &WITH_TEN, &WITH_TEN).await
}

/// Nothing is written on the fork here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_finds_its_own_after_a_fork_was_compacted() -> Result<()> {
    let inherited = [1, 2, 3, 4, 5];
    for statement in ["CALL uni.admin.compact()", "VACUUM"] {
        assert_route(Route::Statement(statement), &inherited, &inherited).await?;
    }
    Ok(())
}

/// A bulk load on a fork fills the derived column of a multi-vector index, so
/// the fork finds what it loaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_finds_what_it_loaded_by_a_multi_vector_index() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path(), config()).await?;
    db.schema()
        .label("Doc")
        .property("id", DataType::Int)
        .property(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 8 })),
        )
        .apply()
        .await?;
    // Document `id` has one token, the unit vector of dimension `id`.
    let doc = |id: usize| {
        let mut token = vec![0.0_f32; 8];
        token[id] = 1.0;
        HashMap::from([
            ("id".to_owned(), Value::Int(id as i64)),
            ("tokens".to_owned(), Value::List(vec![Value::Vector(token)])),
        ])
    };
    let session = db.session();
    let tx = session.tx().await?;
    for id in 0..4 {
        tx.execute_with("CREATE (n:Doc) SET n = $props")
            .param("props", Value::Map(doc(id)))
            .run()
            .await?;
    }
    tx.commit().await?;
    db.flush().await?;
    session
        .run(
            "CREATE VECTOR INDEX tok_idx FOR (d:Doc) ON (d.tokens) OPTIONS \
             {type: 'muvera', k_sim: 4, reps: 8, d_proj: 8, inner: 'flat'}",
        )
        .await?;

    let fork = session.fork("f").await?;
    let tx = fork.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![doc(6), doc(7)]).await?;
    bulk.commit().await?;
    tx.commit().await?;

    for id in [2, 6, 7] {
        let mut token = ["0.0"; 8];
        token[id] = "1.0";
        let query = format!(
            "CALL uni.vector.query('Doc', 'tokens', [[{}]], 1, null, null, {{}}) \
             YIELD node RETURN node.id AS id",
            token.join(", ")
        );
        let found = fork.query(&query).await?;
        assert_eq!(found.rows()[0].get::<i64>("id")?, id as i64, "{query}");
    }
    let count = session.query("MATCH (d:Doc) RETURN count(d) AS c").await?;
    assert_eq!(count.rows()[0].get::<i64>("c")?, 4, "primary");
    Ok(())
}
