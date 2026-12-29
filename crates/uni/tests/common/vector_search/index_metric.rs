// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a vector index declares holds whatever became of its artifact, and the
//! index declared by default can be built.
//!
//! A search took the metric only from an index recorded `ONLINE`. During a
//! rebuild, after a build that failed or a crash, a cosine index ranked by L2,
//! with no error. The build in turn was given the "not named" sub-vector count,
//! 0: from 256 rows on it was refused, with the statement reporting success, and
//! below that the index was recorded and then failed every compaction of its
//! label once the table had grown.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context, Result};
use uni_common::core::schema::{
    DistanceMetric, IndexDefinition, IndexMetadata, IndexStatus, VectorIndexConfig, VectorIndexType,
};
use uni_db::{DataType, Session, Uni, Value};
use uni_store::backend::types as storage;
use uni_store::fork::ForkLocalIndexKind;

const STATUSES: [IndexStatus; 4] = [
    IndexStatus::Online,
    IndexStatus::Building,
    IndexStatus::Stale,
    IndexStatus::Failed,
];

/// The angle of row `k` to the query.
fn angle(k: i64) -> f64 {
    k as f64 * 0.05
}

/// Row `k`, at `angle(k)` to the query `[1, 0, 0, 0]`. The ten nearest by angle
/// are ten times as long, so by L2 every other row is nearer than they are; by
/// cosine and by dot product the order is `k`.
fn row(k: i64) -> Value {
    let length = if k < 10 { 10.0 } else { 1.0 };
    let (sin, cos) = angle(k).sin_cos();
    Value::Vector(vec![(length * cos) as f32, (length * sin) as f32, 0.0, 0.0])
}

fn query() -> Value {
    Value::Vector(vec![1.0, 0.0, 0.0, 0.0])
}

/// The score a cosine search yields for row `k`.
fn cosine_score(k: i64) -> f64 {
    (1.0 + angle(k).cos()) / 2.0
}

async fn insert(db: &Uni, label: &str, rows: Vec<HashMap<String, Value>>) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices(label, rows).await?;
    tx.commit().await?;
    Ok(())
}

/// `(k, value of the named column)` of each row, in order.
async fn ranked(session: &Session, cypher: &str) -> Result<Vec<(i64, f64)>> {
    let rows = session
        .query_with(cypher)
        .param("q", query())
        .fetch_all()
        .await
        .with_context(|| cypher.to_string())?;
    rows.rows()
        .iter()
        .map(|row| Ok((row.get::<i64>("k")?, row.get::<f64>("score")?)))
        .collect()
}

fn keys(rows: &[(i64, f64)]) -> Vec<i64> {
    rows.iter().map(|(k, _)| *k).collect()
}

fn status(db: &Uni, index: &str) -> Option<IndexStatus> {
    db.indexes()
        .list(None)
        .into_iter()
        .find(|idx| idx.name() == index)
        .map(|idx| idx.metadata().status.clone())
}

fn sub_vectors(db: &Uni, index: &str) -> Option<u32> {
    db.indexes()
        .list(None)
        .into_iter()
        .find_map(|idx| match idx {
            IndexDefinition::Vector(config) if config.name == index => match config.index_type {
                VectorIndexType::IvfPq {
                    num_sub_vectors, ..
                }
                | VectorIndexType::HnswPq {
                    num_sub_vectors, ..
                } => Some(num_sub_vectors),
                _ => None,
            },
            _ => None,
        })
}

/// Whether storage has an index of the name on `label`'s table, and whether
/// it covers rows.
async fn artifact(db: &Uni, label: &str, index: &str) -> Result<Option<bool>> {
    let artifacts = db
        .storage()
        .head_backend()
        .list_indexes(&format!("vertices_{label}"))
        .await?;
    let covers: Vec<bool> = artifacts
        .iter()
        .filter(|info| info.name == index)
        .map(|info| info.covers_rows)
        .collect();
    Ok((!covers.is_empty()).then(|| covers.contains(&true)))
}

/// Every way to search by a vector, each against the exact answer.
async fn check_searches(session: &Session, metric: &DistanceMetric, what: &str) -> Result<()> {
    let nearest = ranked(
        session,
        "CALL uni.vector.query('Doc', 'emb', $q, 5) YIELD node, score \
         RETURN node.k AS k, score ORDER BY score DESC",
    )
    .await?;
    assert_eq!(keys(&nearest), [0, 1, 2, 3, 4], "{what}: vector.query");

    let mut predicate = ranked(
        session,
        "MATCH (d:Doc) WHERE d.emb ~= $q RETURN d.k AS k, 0.0 AS score LIMIT 5",
    )
    .await?;
    predicate.sort_by_key(|(k, _)| *k);
    assert_eq!(keys(&predicate), [0, 1, 2, 3, 4], "{what}: ~=");

    let hybrid = ranked(
        session,
        "CALL uni.search('Doc', {vector: 'emb', fts: 'text'}, 'absent', $q, 5) \
         YIELD node, vector_score RETURN node.k AS k, vector_score AS score \
         ORDER BY score DESC",
    )
    .await?;
    assert_eq!(keys(&hybrid), [0, 1, 2, 3, 4], "{what}: uni.search");

    if *metric == DistanceMetric::Cosine {
        for (rows, via) in [(&nearest, "vector.query"), (&hybrid, "uni.search")] {
            for (k, score) in rows {
                assert!(
                    (score - cosine_score(*k)).abs() < 1e-4,
                    "{what}: {via} scores row {k} {score}, not {}",
                    cosine_score(*k)
                );
            }
        }
        // Between the scores of rows 6 and 7.
        let least = f64::midpoint(cosine_score(6), cosine_score(7));
        let passing = ranked(
            session,
            &format!(
                "CALL uni.vector.query('Doc', 'emb', $q, 40, null, {least}, {{}}) \
                 YIELD node, score RETURN node.k AS k, score ORDER BY score DESC"
            ),
        )
        .await?;
        assert_eq!(keys(&passing), [0, 1, 2, 3, 4, 5, 6], "{what}: threshold");
    }
    Ok(())
}

/// The declared metric ranks, scores and filters whatever the status of the
/// index, over flushed and unflushed rows and on a fork.
#[tokio::test(flavor = "multi_thread")]
async fn metric_holds_in_every_status() -> Result<()> {
    for metric in [DistanceMetric::Cosine, DistanceMetric::Dot] {
        let name = if metric == DistanceMetric::Cosine {
            "cosine"
        } else {
            "dot"
        };
        let db = Uni::temporary().build().await?;
        db.schema()
            .label("Doc")
            .property("k", DataType::Int64)
            .property("text", DataType::String)
            .property("emb", DataType::Vector { dimensions: 4 })
            .apply()
            .await?;
        let rows = |ks: Vec<i64>| -> Vec<HashMap<String, Value>> {
            ks.into_iter()
                .map(|k| {
                    HashMap::from([
                        ("k".to_string(), Value::Int(k)),
                        ("text".to_string(), Value::String("word".to_string())),
                        ("emb".to_string(), row(k)),
                    ])
                })
                .collect()
        };
        // Row 2 stays unflushed at first.
        insert(&db, "Doc", rows((0..40).filter(|k| *k != 2).collect())).await?;
        db.flush().await?;
        let session = db.session();
        session
            .run("CREATE FULLTEXT INDEX doc_text FOR (d:Doc) ON EACH [d.text]")
            .await?;
        session
            .run(&format!(
                "CREATE VECTOR INDEX doc_emb FOR (d:Doc) ON (d.emb) \
                 OPTIONS {{type: 'flat', metric: '{name}'}}"
            ))
            .await?;
        assert_eq!(status(&db, "doc_emb"), Some(IndexStatus::Online), "{name}");
        insert(&db, "Doc", rows(vec![2])).await?;

        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for (at, status) in STATUSES.iter().enumerate() {
                db.schema_manager()
                    .update_index_metadata("doc_emb", |meta| meta.status = status.clone())?;
                let what = format!("{name}, {status:?}, flushed: {flushed}");
                check_searches(&session, &metric, &what).await?;
                if flushed {
                    let fork = session.fork(format!("fork{at}")).await?;
                    check_searches(&fork, &metric, &format!("{what}, on a fork")).await?;
                }
            }
        }
    }
    Ok(())
}

/// An index on a multi-vector column with a metric no ANN index has there is
/// complete without an artifact, and a rebuild is no failure. Storage refuses to
/// build one, which the statement used to pass over.
#[tokio::test(flavor = "multi_thread")]
async fn multi_vector_index_without_a_backend_is_searched_exactly() -> Result<()> {
    for (metric, nearest) in [("l2", 10), ("dot", 0)] {
        let db = Uni::temporary().build().await?;
        db.schema()
            .label("Doc")
            .property("k", DataType::Int64)
            .property(
                "tokens",
                DataType::List(Box::new(DataType::Vector { dimensions: 4 })),
            )
            .apply()
            .await?;
        let rows = (0..20)
            .map(|k| {
                HashMap::from([
                    ("k".to_string(), Value::Int(k)),
                    ("tokens".to_string(), Value::List(vec![row(k)])),
                ])
            })
            .collect();
        insert(&db, "Doc", rows).await?;
        db.flush().await?;
        db.session()
            .run(&format!(
                "CREATE VECTOR INDEX tokens FOR (d:Doc) ON (d.tokens) \
                 OPTIONS {{type: 'ivf_flat', partitions: 2, metric: '{metric}'}}"
            ))
            .await?;
        db.indexes().rebuild("Doc", false).await?;
        assert_eq!(status(&db, "tokens"), Some(IndexStatus::Online), "{metric}");
        assert_eq!(artifact(&db, "Doc", "tokens").await?, None, "{metric}");
        let found = db
            .session()
            .query_with(
                "CALL uni.vector.query('Doc', 'tokens', $q, 1) YIELD node RETURN node.k AS k",
            )
            .param("q", Value::List(vec![query()]))
            .fetch_all()
            .await?;
        assert_eq!(found.rows()[0].get::<i64>("k")?, nearest, "{metric}");
    }
    Ok(())
}

/// The index types, and whether each trains PQ codebooks.
const KINDS: [(&str, bool); 8] = [
    ("ivf_pq", true),
    ("flat", false),
    ("ivf_flat", false),
    ("ivf_sq", false),
    ("ivf_rq", false),
    ("hnsw_flat", false),
    ("hnsw_sq", false),
    ("hnsw_pq", true),
];

/// The property an index of `kind` is on. Not `kind` itself: see
/// `a_property_named_like_a_column_of_the_build`.
fn column(kind: &str) -> String {
    format!("of_{kind}")
}

const DIMENSIONS: [usize; 7] = [2, 8, 20, 50, 64, 100, 300];

/// A vector of `dimensions` components, different for each `k`.
fn scattered(k: i64, dimensions: usize) -> Value {
    let mut state = (k as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
    };
    // The first outputs of near seeds are alike.
    for _ in 0..8 {
        next();
    }
    Value::Vector((0..dimensions).map(|_| next()).collect())
}

/// Declares every kind of index with no option but its type over `rows` rows
/// of each dimension, and reopens the store.
async fn default_indexes_over(rows: i64) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf8")?;
    let db = Uni::open(path).build().await?;
    for dimensions in DIMENSIONS {
        let label = format!("D{dimensions}");
        let mut schema = db.schema().label(&label).property("k", DataType::Int64);
        for (kind, _) in KINDS {
            schema = schema.property(&column(kind), DataType::Vector { dimensions });
        }
        schema.apply().await?;
        let vertices = (0..rows)
            .map(|k| {
                let mut row = HashMap::from([("k".to_string(), Value::Int(k))]);
                for (kind, _) in KINDS {
                    row.insert(column(kind), scattered(k, dimensions));
                }
                row
            })
            .collect();
        insert(&db, &label, vertices).await?;
    }
    db.flush().await?;

    let buildable = |kind: &str, dimensions: usize| kind != "ivf_rq" || dimensions % 8 == 0;
    for dimensions in DIMENSIONS {
        for (kind, _) in KINDS {
            let name = format!("i{dimensions}_{kind}");
            let created = db
                .session()
                .run(&format!(
                    "CREATE VECTOR INDEX {name} FOR (d:D{dimensions}) ON (d.{}) \
                     OPTIONS {{type: '{kind}'}}",
                    column(kind)
                ))
                .await;
            if buildable(kind, dimensions) {
                created.with_context(|| format!("{name} over {rows} rows"))?;
            } else {
                let e = created.expect_err("RaBitQ codes are whole bytes");
                assert!(e.to_string().contains("multiple of 8"), "{name}: {e}");
                assert_eq!(status(&db, &name), None, "{name} is recorded");
            }
        }
    }
    let mut versions = Vec::new();
    for dimensions in DIMENSIONS {
        versions.push(
            db.storage()
                .head_backend()
                .get_table_version(&format!("vertices_D{dimensions}"))
                .await?,
        );
    }
    check_default_indexes(&db, rows, buildable).await?;
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    check_default_indexes(&db, rows, buildable).await?;
    for (dimensions, version) in DIMENSIONS.into_iter().zip(versions) {
        assert_eq!(
            db.storage()
                .head_backend()
                .get_table_version(&format!("vertices_D{dimensions}"))
                .await?,
            version,
            "dimension {dimensions}, {rows} rows: an open built an index again"
        );
    }
    db.shutdown().await?;
    Ok(())
}

async fn check_default_indexes(
    db: &Uni,
    rows: i64,
    buildable: impl Fn(&str, usize) -> bool,
) -> Result<()> {
    for dimensions in DIMENSIONS {
        let label = format!("D{dimensions}");
        for (kind, trained) in KINDS {
            if !buildable(kind, dimensions) {
                continue;
            }
            let name = format!("i{dimensions}_{kind}");
            let what = format!("{name} over {rows} rows");
            assert_eq!(status(db, &name), Some(IndexStatus::Online), "{what}");
            // PQ needs 256 vectors to train on; before, the index is recorded
            // and searches compare every row.
            assert_eq!(
                artifact(db, &label, &name).await?,
                Some(!trained || rows >= 256),
                "{what}"
            );
            if trained {
                let count = sub_vectors(db, &name).context("a PQ index")? as usize;
                assert!(
                    count > 0 && dimensions.is_multiple_of(count),
                    "{what}: {count}"
                );
            }
            let wanted = rows / 3;
            let found = db
                .session()
                .query_with(&format!(
                    "CALL uni.vector.query('{label}', '{}', $q, 1, null, null, \
                     {{nprobes: 300, refine_factor: 300}}) YIELD node RETURN node.k AS k",
                    column(kind)
                ))
                .param("q", scattered(wanted, dimensions))
                .fetch_all()
                .await
                .with_context(|| what.clone())?;
            assert_eq!(found.rows().len(), 1, "{what}");
            assert_eq!(found.rows()[0].get::<i64>("k")?, wanted, "{what}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn default_index_over_existing_rows_5() -> Result<()> {
    default_indexes_over(5).await
}

#[tokio::test(flavor = "multi_thread")]
async fn default_index_over_existing_rows_200() -> Result<()> {
    default_indexes_over(200).await
}

#[tokio::test(flavor = "multi_thread")]
async fn default_index_over_existing_rows_300() -> Result<()> {
    default_indexes_over(300).await
}

/// `Doc {k, emb}` of 20 dimensions.
async fn declare_docs(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property("emb", DataType::Vector { dimensions: 20 })
        .apply()
        .await?;
    Ok(())
}

async fn add_docs(db: &Uni, ks: std::ops::Range<i64>) -> Result<()> {
    let rows = ks
        .map(|k| {
            HashMap::from([
                ("k".to_string(), Value::Int(k)),
                ("emb".to_string(), scattered(k, 20)),
            ])
        })
        .collect();
    insert(db, "Doc", rows).await?;
    db.flush().await?;
    Ok(())
}

/// The index an earlier release left: recorded over too few rows to train on,
/// with the sub-vector count 0, which no later training accepts.
async fn plant_untrainable_artifact(db: &Uni, index: &str) -> Result<()> {
    let params = storage::VectorIndexParams {
        metric: storage::DistanceMetric::Cosine,
        kind: storage::VectorIndexKind::IvfPq {
            num_partitions: 256,
            num_sub_vectors: 0,
            num_bits: 8,
        },
    };
    db.storage()
        .head_backend()
        .create_vector_index("vertices_Doc", "emb", index, params)
        .await?;
    db.storage().publish_cut().await?;
    Ok(())
}

/// An index declared over 100 rows is trained when the label, grown to 500, is
/// compacted.
#[tokio::test(flavor = "multi_thread")]
async fn small_index_does_not_block_compaction() -> Result<()> {
    let db = Uni::temporary().build().await?;
    declare_docs(&db).await?;
    add_docs(&db, 0..100).await?;
    db.session()
        .run("CREATE VECTOR INDEX doc_emb FOR (d:Doc) ON (d.emb)")
        .await?;
    db.session()
        .run("CREATE INDEX doc_k FOR (d:Doc) ON (d.k)")
        .await?;
    // Two flushes: rows `doc_k` covers are not merged with rows it lacks.
    add_docs(&db, 100..300).await?;
    add_docs(&db, 300..500).await?;
    assert_eq!(artifact(&db, "Doc", "doc_emb").await?, Some(false));

    let stats = db.compaction().compact("Doc").await?;
    assert!(stats.fragments_removed > 0, "premise: {stats:?}");
    assert_eq!(artifact(&db, "Doc", "doc_emb").await?, Some(true));
    assert_eq!(status(&db, "doc_emb"), Some(IndexStatus::Online));
    assert_eq!(status(&db, "doc_k"), Some(IndexStatus::Online));
    Ok(())
}

/// One index that can never be brought up to date keeps neither the label from
/// being compacted nor its other indexes from being so; it is recorded `Stale`,
/// and the next open builds it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_index_does_not_block_compaction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf8")?;
    let db = Uni::open(path).build().await?;
    declare_docs(&db).await?;
    add_docs(&db, 0..100).await?;
    db.session()
        .run("CREATE VECTOR INDEX doc_emb FOR (d:Doc) ON (d.emb)")
        .await?;
    // `aaa` and `zzz`, so that one of them is optimized after `doc_emb`
    // whichever way the names are ordered. Recorded past the checks of a
    // declaration: earlier releases took several indexes on one property.
    for index in ["aaa", "zzz"] {
        db.schema_manager()
            .add_index(IndexDefinition::Vector(VectorIndexConfig {
                name: index.to_string(),
                label: "Doc".to_string(),
                property: "emb".to_string(),
                index_type: VectorIndexType::IvfPq {
                    num_partitions: 256,
                    num_sub_vectors: 5,
                    bits_per_subvector: 8,
                },
                metric: DistanceMetric::Cosine,
                embedding_config: None,
                metadata: IndexMetadata::default(),
                default_refine_factor: None,
            }))?;
    }
    db.schema_manager().save().await?;
    db.indexes().rebuild("Doc", false).await?;
    plant_untrainable_artifact(&db, "doc_emb").await?;
    add_docs(&db, 100..500).await?;

    // Twice: a compaction whose commits went unrecorded trips the write fence.
    for run in 0..2 {
        db.compaction()
            .compact("Doc")
            .await
            .with_context(|| format!("compaction {run}"))?;
        assert_eq!(status(&db, "doc_emb"), Some(IndexStatus::Stale));
        for index in ["aaa", "zzz"] {
            assert_eq!(status(&db, index), Some(IndexStatus::Online), "{index}");
            assert_eq!(artifact(&db, "Doc", index).await?, Some(true), "{index}");
        }
        assert_eq!(artifact(&db, "Doc", "doc_emb").await?, Some(false));
        add_docs(&db, 500 + run..501 + run).await?;
    }
    let count = db
        .session()
        .query("MATCH (d:Doc) RETURN count(d) AS n")
        .await?;
    assert_eq!(count.rows()[0].get::<i64>("n")?, 502);
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    assert_eq!(status(&db, "doc_emb"), Some(IndexStatus::Online));
    assert_eq!(artifact(&db, "Doc", "doc_emb").await?, Some(true));
    db.shutdown().await?;
    Ok(())
}

/// A writable open builds a `Stale` vector index with no artifact, with a
/// sub-vector count that divides the dimension in place of the stored one, and
/// one recorded `Online` whose artifact covers nothing though there are rows to
/// train on. A read-only open changes nothing and answers right.
#[tokio::test(flavor = "multi_thread")]
async fn stale_index_is_rebuilt_at_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf8")?;
    let db = Uni::open(path).build().await?;
    declare_docs(&db).await?;
    add_docs(&db, 0..100).await?;
    db.session()
        .run("CREATE VECTOR INDEX untrained FOR (d:Doc) ON (d.emb)")
        .await?;
    plant_untrainable_artifact(&db, "untrained").await?;
    add_docs(&db, 100..400).await?;
    // As a build that 6.0 gave the sub-vector count 0 left the catalog.
    db.schema_manager()
        .add_index(IndexDefinition::Vector(VectorIndexConfig {
            name: "stale".to_string(),
            label: "Doc".to_string(),
            property: "emb".to_string(),
            index_type: VectorIndexType::IvfPq {
                num_partitions: 256,
                num_sub_vectors: 16,
                bits_per_subvector: 8,
            },
            metric: DistanceMetric::Cosine,
            embedding_config: None,
            metadata: IndexMetadata {
                status: IndexStatus::Stale,
                ..Default::default()
            },
            default_refine_factor: None,
        }))?;
    db.schema_manager().save().await?;
    db.shutdown().await?;

    let nearest = async |db: &Uni| -> Result<i64> {
        let found = db
            .session()
            .query_with("CALL uni.vector.query('Doc', 'emb', $q, 1) YIELD node RETURN node.k AS k")
            .param("q", scattered(123, 20))
            .fetch_all()
            .await?;
        Ok(found.rows()[0].get::<i64>("k")?)
    };

    let db = Uni::open(path).read_only().build().await?;
    assert_eq!(status(&db, "stale"), Some(IndexStatus::Stale));
    assert_eq!(artifact(&db, "Doc", "stale").await?, None);
    assert_eq!(artifact(&db, "Doc", "untrained").await?, Some(false));
    assert_eq!(nearest(&db).await?, 123);
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    for index in ["stale", "untrained"] {
        assert_eq!(status(&db, index), Some(IndexStatus::Online), "{index}");
        assert_eq!(artifact(&db, "Doc", index).await?, Some(true), "{index}");
        assert_eq!(sub_vectors(&db, index), Some(20), "{index}");
    }
    assert_eq!(nearest(&db).await?, 123);
    db.shutdown().await?;
    Ok(())
}

/// A sub-vector count that does not divide the dimension is refused, also where
/// it is larger than the dimension: it was recorded and never built.
#[tokio::test(flavor = "multi_thread")]
async fn sub_vectors_that_do_not_divide_are_refused() -> Result<()> {
    let db = Uni::temporary().build().await?;
    declare_docs(&db).await?;
    for (count, fits) in [(16, false), (40, false), (3, false), (10, true)] {
        let created = db
            .session()
            .run(&format!(
                "CREATE VECTOR INDEX sub{count} FOR (d:Doc) ON (d.emb) \
                 OPTIONS {{type: 'ivf_pq', sub_vectors: {count}}}"
            ))
            .await;
        assert_eq!(created.is_ok(), fits, "{count}: {created:?}");
        if let Err(e) = created {
            assert!(e.to_string().contains("num_sub_vectors"), "{count}: {e}");
        }
        let recorded = fits.then_some(count);
        assert_eq!(sub_vectors(&db, &format!("sub{count}")), recorded);
    }
    Ok(())
}

/// A property may have the name of a column the build adds to its batches. Such
/// a batch was taken for one already encoded, and the build panicked.
#[tokio::test(flavor = "multi_thread")]
async fn a_property_named_like_a_column_of_the_build() -> Result<()> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property_nullable("flat", DataType::Vector { dimensions: 8 })
        .apply()
        .await?;
    let rows = (0..300)
        .map(|k| {
            HashMap::from([
                ("k".to_string(), Value::Int(k)),
                ("flat".to_string(), scattered(k, 8)),
            ])
        })
        .collect();
    insert(&db, "Doc", rows).await?;
    db.flush().await?;
    for (kind, _) in KINDS {
        let name = format!("by_{kind}");
        let created = db
            .session()
            .run(&format!(
                "CREATE VECTOR INDEX {name} FOR (d:Doc) ON (d.flat) OPTIONS {{type: '{kind}'}}"
            ))
            .await;
        if kind.ends_with("flat") {
            let e = created.expect_err(kind).to_string();
            assert!(e.contains("property named 'flat'"), "{kind}: {e}");
            assert_eq!(status(&db, &name), None, "{kind} is recorded");
            continue;
        }
        created.with_context(|| name.clone())?;
        assert_eq!(artifact(&db, "Doc", &name).await?, Some(true), "{kind}");
        let found = db
            .session()
            .query_with("CALL uni.vector.query('Doc', 'flat', $q, 1) YIELD node RETURN node.k AS k")
            .param("q", scattered(123, 8))
            .fetch_all()
            .await?;
        assert_eq!(found.rows()[0].get::<i64>("k")?, 123, "{kind}");
        db.session().run(&format!("DROP INDEX {name}")).await?;
    }
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute("CREATE (:Doc {k: 1000})").await?;
    tx.commit().await?;
    fork.flush().await?;
    let e = fork
        .build_fork_local_index("Doc", "flat", ForkLocalIndexKind::Vector)
        .await
        .expect_err("a flat index on the fork");
    assert!(format!("{e:?}").contains("property named 'flat'"), "{e:?}");
    Ok(())
}

/// An index over rows none of which has a vector is complete: it stays `ONLINE`
/// through compactions, and is trained once there are vectors.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_over_rows_without_vectors_waits_for_them() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let mut schema = db.schema().label("Doc").property("k", DataType::Int64);
    for (kind, _) in KINDS {
        schema = schema.property_nullable(&column(kind), DataType::Vector { dimensions: 8 });
    }
    schema
        .property_nullable(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 8 })),
        )
        .apply()
        .await?;
    let bare = |ks: std::ops::Range<i64>| -> Vec<HashMap<String, Value>> {
        ks.map(|k| {
            HashMap::from([
                ("k".to_string(), Value::Int(k)),
                ("tokens".to_string(), Value::List(Vec::new())),
            ])
        })
        .collect()
    };
    insert(&db, "Doc", bare(0..10)).await?;
    db.flush().await?;
    let mut names = Vec::new();
    for (kind, _) in KINDS {
        let name = format!("i_{kind}");
        db.session()
            .run(&format!(
                "CREATE VECTOR INDEX {name} FOR (d:Doc) ON (d.{}) OPTIONS {{type: '{kind}'}}",
                column(kind)
            ))
            .await
            .with_context(|| name.clone())?;
        names.push(name);
    }
    db.session()
        .run(
            "CREATE VECTOR INDEX i_tokens FOR (d:Doc) ON (d.tokens) \
             OPTIONS {type: 'ivf_flat', partitions: 1, metric: 'cosine'}",
        )
        .await?;
    names.push("i_tokens".to_string());

    // Twice, with nothing to train on, then with vectors.
    for round in 0..3_i64 {
        let from = 1000 * (round + 1);
        let mut rows = bare(from..from + 300);
        if round == 2 {
            for (row, k) in rows.iter_mut().zip(from..) {
                for (kind, _) in KINDS {
                    row.insert(column(kind), scattered(k, 8));
                }
                row.insert("tokens".to_string(), Value::List(vec![scattered(k, 8)]));
            }
        }
        insert(&db, "Doc", rows).await?;
        db.flush().await?;
        db.compaction().compact("Doc").await?;
        for name in &names {
            let what = format!("{name}, round {round}");
            assert_eq!(status(&db, name), Some(IndexStatus::Online), "{what}");
            assert_eq!(
                artifact(&db, "Doc", name).await?,
                Some(round == 2),
                "{what}"
            );
        }
    }
    for (kind, _) in KINDS {
        let found = db
            .session()
            .query_with(&format!(
                "CALL uni.vector.query('Doc', '{}', $q, 1, null, null, \
                 {{nprobes: 300, refine_factor: 300}}) YIELD node RETURN node.k AS k",
                column(kind)
            ))
            .param("q", scattered(3123, 8))
            .fetch_all()
            .await?;
        assert_eq!(found.rows()[0].get::<i64>("k")?, 3123, "{kind}");
    }
    Ok(())
}
