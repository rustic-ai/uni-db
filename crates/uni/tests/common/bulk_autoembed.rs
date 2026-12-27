// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Bulk ingest honours every declared-column rule a Cypher write honours.
//!
//! - Auto-embedding: `BulkWriter::insert_vertices` (and so the streaming
//!   appender and the Python and OGM bulk paths built on it) fills an
//!   auto-embedded column exactly as `CREATE` does. It used to store NULL.
//! - Every label of a multi-label vertex that declares auto-embedding is
//!   embedded, on every write path, not only the first label.
//! - The vector-dimension check is a type check: it runs whether or not
//!   constraint validation is on.
//! - A value written outside Cypher is stored in its declared form (a float
//!   list in a vector column is a `Vector`, an integer in a float column a
//!   float, a CRDT the validated map), so its content UID equals the UID of the
//!   same row written by Cypher.
//! - `defer_vector_indexes` / `defer_scalar_indexes` each defer exactly their
//!   own kind of index, with or without `async_indexes`.
//!
//! Mock convention (as in `autoembed_parity.rs`): the dense model returns
//! `[word_count; DIM]`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(bulk_autoembed)'

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use arrow_array::{Array, FixedSizeBinaryArray, StringArray};
use async_trait::async_trait;
use uni_common::UniConfig;
use uni_common::core::schema::{IndexDefinition, IndexStatus};
use uni_db::store::backend::table_names::vertex_table_name;
use uni_db::store::backend::types::ScanRequest;
use uni_db::{
    CrdtType, DataType, EmbeddingCfg, IndexType, ModelAliasSpec, ModelTask, ScalarType, Uni, Value,
    VectorAlgo, VectorIndexCfg, VectorMetric, WarmupPolicy,
};
use uni_xervo::runtime::ModelRuntime;
use uni_xervo::traits::{
    EmbedResult, EmbeddingModel, LoadedModelHandle, ModelInfo, ModelProvider, ProviderCapabilities,
    ProviderHealth,
};

const DIM: usize = 4;

// ─────────────────────────── mock model ───────────────────────────

/// Dense mock: `[word_count; DIM]`. Counts calls and texts; fails the call
/// numbered `fail_on_call` (1-based) when set.
struct DenseMock {
    calls: Arc<AtomicUsize>,
    texts: Arc<AtomicUsize>,
    fail_on_call: Option<usize>,
}

impl ModelInfo for DenseMock {
    fn model_id(&self) -> &str {
        "mock-dense"
    }
}

#[async_trait]
impl EmbeddingModel for DenseMock {
    async fn embed(&self, texts: &[&str]) -> uni_xervo::error::Result<EmbedResult> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_on_call == Some(call) {
            return Err(uni_xervo::error::RuntimeError::InferenceError(
                "mock inference failure".to_string(),
            ));
        }
        self.texts.fetch_add(texts.len(), Ordering::SeqCst);
        Ok(EmbedResult {
            vectors: texts
                .iter()
                .map(|t| vec![t.split_whitespace().count() as f32; DIM])
                .collect(),
            usage: None,
        })
    }

    fn dimensions(&self) -> u32 {
        DIM as u32
    }
}

struct DenseProvider {
    calls: Arc<AtomicUsize>,
    texts: Arc<AtomicUsize>,
    fail_on_call: Option<usize>,
}

#[async_trait]
impl ModelProvider for DenseProvider {
    fn provider_id(&self) -> &'static str {
        "mock/dense"
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            supported_tasks: vec![ModelTask::Embed],
        }
    }

    async fn load(&self, _spec: &ModelAliasSpec) -> uni_xervo::error::Result<LoadedModelHandle> {
        let model: Arc<dyn EmbeddingModel> = Arc::new(DenseMock {
            calls: self.calls.clone(),
            texts: self.texts.clone(),
            fail_on_call: self.fail_on_call,
        });
        Ok(Arc::new(model) as LoadedModelHandle)
    }

    async fn health(&self) -> ProviderHealth {
        ProviderHealth::Healthy
    }
}

/// Call and text counters of a mock runtime.
#[derive(Clone, Default)]
struct Counters {
    calls: Arc<AtomicUsize>,
    texts: Arc<AtomicUsize>,
}

impl Counters {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

async fn runtime(counters: &Counters, fail_on_call: Option<usize>) -> Arc<ModelRuntime> {
    ModelRuntime::builder()
        .register_provider(DenseProvider {
            calls: counters.calls.clone(),
            texts: counters.texts.clone(),
            fail_on_call,
        })
        .catalog(vec![ModelAliasSpec {
            alias: "d/mock".to_string(),
            task: ModelTask::Embed,
            provider_id: "mock/dense".to_string(),
            model_id: "mock-dense".to_string(),
            revision: None,
            warmup: WarmupPolicy::Lazy,
            required: false,
            timeout: None,
            load_timeout: None,
            retry: None,
            options: serde_json::json!({}),
        }])
        .build()
        .await
        .expect("mock runtime builds")
}

fn emb_cfg() -> EmbeddingCfg {
    EmbeddingCfg {
        alias: "d/mock".to_string(),
        source_properties: vec!["content".to_string()],
        batch_size: 16,
        document_prefix: None,
        query_prefix: None,
    }
}

/// A database whose `Doc` label auto-embeds `content` into `emb`.
///
/// `with_runtime` installs the mock model; `emb_not_null` declares `emb`
/// NOT NULL. A `Chunk` label with no embedding config is declared too, for
/// the multi-label cases.
async fn open_db(
    counters: &Counters,
    with_runtime: bool,
    fail_on_call: Option<usize>,
    emb_not_null: bool,
    config: UniConfig,
) -> Result<Uni> {
    let mut builder = Uni::temporary().config(config);
    if with_runtime {
        builder = builder.xervo_runtime(runtime(counters, fail_on_call).await);
    }
    let db = builder.build().await?;
    let label = db
        .schema()
        .label("Doc")
        .property("title", DataType::String)
        .property("content", DataType::String)
        .property_nullable("score", DataType::Float64);
    let label = if emb_not_null {
        label.property("emb", DataType::Vector { dimensions: DIM })
    } else {
        label.property_nullable("emb", DataType::Vector { dimensions: DIM })
    };
    label
        .index(
            "emb",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: Some(emb_cfg()),
            }),
        )
        .done()
        .label("Chunk")
        .property_nullable("seq", DataType::Int64)
        .apply()
        .await?;
    Ok(db)
}

fn doc(title: &str, content: &str) -> HashMap<String, Value> {
    HashMap::from([
        ("title".to_string(), Value::String(title.to_string())),
        ("content".to_string(), Value::String(content.to_string())),
    ])
}

/// `d.emb` of the `Doc` titled `title`, as floats; empty when NULL.
async fn read_emb(db: &Uni, title: &str) -> Result<Vec<f64>> {
    let res = db
        .session()
        .query(&format!(
            "MATCH (d:Doc {{title: '{title}'}}) RETURN d.emb AS e"
        ))
        .await?;
    anyhow::ensure!(!res.rows().is_empty(), "no Doc titled {title}");
    let v = res.rows()[0].value("e").cloned().unwrap_or(Value::Null);
    Ok(serde_json::from_value(v.into()).unwrap_or_default())
}

async fn count_docs(db: &Uni) -> Result<i64> {
    let res = db
        .session()
        .query("MATCH (d:Doc) RETURN count(d) AS n")
        .await?;
    Ok(res.rows()[0].get::<i64>("n")?)
}

/// Stored `_uid` of every `Doc` row by title (newest row per title).
async fn stored_uids(db: &Uni) -> Result<BTreeMap<String, Vec<u8>>> {
    db.flush().await?;
    let batches = db
        .storage()
        .head_backend()
        .scan(ScanRequest::all(vertex_table_name("Doc")))
        .await?;
    let mut out = BTreeMap::new();
    for batch in batches {
        let titles = batch
            .column_by_name("title")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>().cloned())
            .expect("title column");
        let uids = batch
            .column_by_name("_uid")
            .and_then(|c| c.as_any().downcast_ref::<FixedSizeBinaryArray>().cloned())
            .expect("_uid column");
        for i in 0..batch.num_rows() {
            if !titles.is_null(i) {
                out.insert(titles.value(i).to_string(), uids.value(i).to_vec());
            }
        }
    }
    Ok(out)
}

// ─────────────────────────── auto-embed on the bulk paths ───────────────────────────

#[tokio::test]
async fn bulk_writer_fills_dense_auto_embedding() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![doc("t", "a b c")]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "t").await?, vec![3.0; DIM]);
    Ok(())
}

#[tokio::test]
async fn bulk_writer_fills_auto_embedding_from_record_batch() -> Result<()> {
    use arrow_array::RecordBatch;
    use arrow_schema::{Field, Schema};
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("title", arrow_schema::DataType::Utf8, false),
            Field::new("content", arrow_schema::DataType::Utf8, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["t"])),
            Arc::new(StringArray::from(vec!["a b"])),
        ],
    )?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", batch).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "t").await?, vec![2.0; DIM]);
    Ok(())
}

/// The embedding follows its text in every form of an update, as it does in
/// `SET d.content = ..`: a map kept that of the text before. A vector the caller
/// names in the same map is kept.
#[tokio::test]
async fn an_auto_embedding_follows_its_text_in_every_update() -> Result<()> {
    for flush in [false, true] {
        for defer_embeddings in [false, true] {
            let counters = Counters::default();
            let config = UniConfig {
                defer_embeddings,
                ..UniConfig::default()
            };
            let db = open_db(&counters, true, None, false, config).await?;
            let tx = db.session().tx().await?;
            tx.execute("CREATE (:Doc {title: 't', content: 'a b c'})")
                .await?;
            tx.commit().await?;
            db.flush().await?;
            for (statement, want) in [
                ("MATCH (d:Doc) SET d += {content: 'a'}", 1.0),
                ("MATCH (d:Doc) SET d.content = 'a b'", 2.0),
                (
                    "MATCH (d:Doc) SET d = {title: 't', content: 'a b c d'}",
                    4.0,
                ),
                (
                    "MATCH (d:Doc) SET d += {content: 'a', emb: [9.0, 9.0, 9.0, 9.0]}",
                    9.0,
                ),
                // Nothing the embedding depends on.
                ("MATCH (d:Doc) SET d += {score: 1.0}", 9.0),
                ("MATCH (d:Doc) SET d += properties(d)", 9.0),
            ] {
                let tx = db.session().tx().await?;
                tx.execute(statement).await?;
                tx.commit().await?;
                // A deferred embedding is there once it is flushed.
                if flush || defer_embeddings {
                    db.flush().await?;
                }
                assert_eq!(
                    read_emb(&db, "t").await?,
                    vec![want; DIM],
                    "{statement} (flush: {flush}, deferred: {defer_embeddings})"
                );
            }
        }
    }
    Ok(())
}

/// `REMOVE` of the text takes the embedding with it, as setting it to null does.
#[tokio::test]
async fn an_auto_embedding_goes_with_its_text() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    db.schema()
        .label("Memo")
        .property_nullable("content", DataType::String)
        .property_nullable("emb", DataType::Vector { dimensions: DIM })
        .index(
            "emb",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: Some(emb_cfg()),
            }),
        )
        .apply()
        .await?;
    let empty = "MATCH (m:Memo) RETURN m.emb IS NULL AS e";
    for removal in ["REMOVE m.content", "SET m.content = null"] {
        for flush in [false, true] {
            let tx = db.session().tx().await?;
            tx.execute("MATCH (m:Memo) DELETE m").await?;
            tx.execute("CREATE (:Memo {content: 'a b'})").await?;
            tx.commit().await?;
            for (statement, want) in [(None, false), (Some(removal), true)] {
                if let Some(statement) = statement {
                    let tx = db.session().tx().await?;
                    tx.execute(&format!("MATCH (m:Memo) {statement}")).await?;
                    tx.commit().await?;
                }
                if flush {
                    db.flush().await?;
                }
                let result = db.session().query(empty).await?;
                assert_eq!(
                    result.rows()[0].get::<bool>("e")?,
                    want,
                    "{statement:?} (flush: {flush})"
                );
            }
        }
    }
    Ok(())
}

/// A target given as `null` (a Python `None`, an OGM model's unset optional
/// field) is absent, as in Cypher: it is embedded, not stored as NULL.
#[tokio::test]
async fn bulk_auto_embed_fills_null_target() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, true, UniConfig::default()).await?;
    let mut row = doc("bw", "a b");
    row.insert("emb".to_string(), Value::Null);
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![row.clone()]).await?;
    bulk.commit().await?;
    row.insert("title".to_string(), Value::String("bi".to_string()));
    tx.bulk_insert_vertices("Doc", vec![row]).await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "bw").await?, vec![2.0; DIM], "bulk writer");
    assert_eq!(
        read_emb(&db, "bi").await?,
        vec![2.0; DIM],
        "bulk_insert_vertices"
    );
    Ok(())
}

#[tokio::test]
async fn appender_fills_dense_auto_embedding() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut appender = tx.appender("Doc").build()?;
    appender.append(doc("t", "a b c d")).await?;
    appender.finish().await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "t").await?, vec![4.0; DIM]);
    Ok(())
}

#[tokio::test]
async fn bulk_writer_auto_embed_preserves_explicit_vector() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let mut row = doc("t", "a b c");
    row.insert("emb".to_string(), Value::Vector(vec![9.0; DIM]));
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![row]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "t").await?, vec![9.0; DIM]);
    assert_eq!(
        counters.calls(),
        0,
        "a supplied vector is never re-embedded"
    );
    Ok(())
}

/// One inference per 256 texts, on the bulk writer and on
/// `bulk_insert_vertices`, so the model's batch tensor is bounded by the
/// chunk, not by the caller's batch.
#[tokio::test]
async fn bulk_auto_embed_chunks_inference() -> Result<()> {
    let rows = |prefix: &str| -> Vec<HashMap<String, Value>> {
        (0..600)
            .map(|i| doc(&format!("{prefix}{i}"), "a b"))
            .collect()
    };

    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", rows("w")).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(
        counters.calls(),
        3,
        "600 texts in chunks of 256 (bulk writer)"
    );
    assert_eq!(read_emb(&db, "w599").await?, vec![2.0; DIM]);

    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("Doc", rows("b")).await?;
    tx.commit().await?;
    assert_eq!(
        counters.calls(),
        3,
        "600 texts in chunks of 256 (bulk_insert_vertices)"
    );
    assert_eq!(read_emb(&db, "b0").await?, vec![2.0; DIM]);
    Ok(())
}

#[tokio::test]
async fn bulk_writer_auto_embed_without_runtime_errors() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, false, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let err = bulk
        .insert_vertices("Doc", vec![doc("t", "a b c")])
        .await
        .expect_err("auto-embed with no runtime must fail the insert");
    assert!(
        format!("{err:#}").contains("runtime not configured"),
        "unexpected error: {err:#}"
    );
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(count_docs(&db).await?, 0, "the failed call stored nothing");
    Ok(())
}

#[tokio::test]
async fn appender_auto_embed_without_runtime_errors() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, false, None, false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut appender = tx.appender("Doc").build()?;
    appender.append(doc("t", "a b c")).await?;
    let err = appender
        .finish()
        .await
        .expect_err("auto-embed with no runtime must fail the append");
    assert!(
        format!("{err:#}").contains("runtime not configured"),
        "unexpected error: {err:#}"
    );
    tx.rollback();
    assert_eq!(count_docs(&db).await?, 0);
    Ok(())
}

/// A failed embed makes its `insert_vertices` call have no effect; rows of
/// earlier calls stay staged and commit.
#[tokio::test]
async fn bulk_writer_auto_embed_failure_leaves_call_unapplied() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, Some(2), false, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![doc("one", "a"), doc("two", "a b")])
        .await?;
    let err = bulk
        .insert_vertices("Doc", vec![doc("three", "a b c")])
        .await
        .expect_err("the second call's inference fails");
    assert!(
        format!("{err:#}").contains("mock inference failure"),
        "unexpected error: {err:#}"
    );
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(count_docs(&db).await?, 2);
    assert_eq!(read_emb(&db, "one").await?, vec![1.0; DIM]);
    assert_eq!(read_emb(&db, "two").await?, vec![2.0; DIM]);
    Ok(())
}

/// A NOT NULL auto-embedded column loads: the vector is filled before the
/// NOT NULL check sees the row.
#[tokio::test]
async fn bulk_writer_auto_embed_not_null_target() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, true, UniConfig::default()).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().validate_constraints(true).build()?;
    bulk.insert_vertices("Doc", vec![doc("t", "a b")]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(read_emb(&db, "t").await?, vec![2.0; DIM]);
    Ok(())
}

/// A NOT NULL auto-embedded column is satisfied by its embedding on a Cypher
/// write, eager or deferred to the flush (`defer_embeddings`): the row does
/// not name the column, the engine fills it.
#[tokio::test]
async fn cypher_auto_embed_not_null_target_eager_and_deferred() -> Result<()> {
    for defer in [false, true] {
        let counters = Counters::default();
        let config = UniConfig {
            defer_embeddings: defer,
            ..UniConfig::default()
        };
        let db = open_db(&counters, true, None, true, config).await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Doc {title: 't', content: 'a b'})")
            .await
            .map_err(|e| anyhow::anyhow!("defer_embeddings: {defer}: {e}"))?;
        tx.commit().await?;
        db.flush().await?;
        assert_eq!(
            read_emb(&db, "t").await?,
            vec![2.0; DIM],
            "defer_embeddings: {defer}"
        );
    }
    Ok(())
}

/// A NOT NULL auto-embedded column declared over existing rows: the old rows
/// keep no vector, a new row is embedded (eager or deferred) and so
/// satisfies the declaration, and a new row the model cannot embed (no
/// source text) is refused.
#[tokio::test]
async fn auto_embed_not_null_target_declared_over_existing_rows() -> Result<()> {
    for defer in [false, true] {
        let counters = Counters::default();
        let db = Uni::temporary()
            .config(UniConfig {
                defer_embeddings: defer,
                ..UniConfig::default()
            })
            .xervo_runtime(runtime(&counters, None).await)
            .build()
            .await?;
        db.schema()
            .label("Doc")
            .property("title", DataType::String)
            .property_nullable("content", DataType::String)
            .apply()
            .await?;
        let s = db.session();
        let tx = s.tx().await?;
        tx.execute("CREATE (:Doc {title: 'old', content: 'x'})")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        db.schema()
            .label("Doc")
            .property("emb", DataType::Vector { dimensions: DIM })
            .index(
                "emb",
                IndexType::Vector(VectorIndexCfg {
                    algorithm: VectorAlgo::Flat,
                    metric: VectorMetric::Cosine,
                    embedding: Some(emb_cfg()),
                }),
            )
            .apply()
            .await?;
        let tx = s.tx().await?;
        tx.execute("CREATE (:Doc {title: 'new', content: 'a b c'})")
            .await
            .map_err(|e| anyhow::anyhow!("defer_embeddings: {defer}: {e}"))?;
        tx.commit().await?;
        db.flush().await?;
        assert_eq!(
            read_emb(&db, "new").await?,
            vec![3.0; DIM],
            "defer: {defer}"
        );
        assert!(read_emb(&db, "old").await?.is_empty(), "defer: {defer}");
        let tx = s.tx().await?;
        match tx.execute("CREATE (:Doc {title: 'no source'})").await {
            Err(uni_db::UniError::Constraint { message }) => {
                assert!(message.contains("emb"), "defer: {defer}: {message}")
            }
            other => panic!("defer: {defer}: a row with nothing to embed: got {other:?}"),
        }
    }
    Ok(())
}

/// A fork's bulk writer embeds with the fork's writer; primary is untouched.
#[tokio::test(flavor = "multi_thread")]
async fn fork_bulk_writer_fills_auto_embedding() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![doc("t", "a b c")]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    let res = fork
        .query("MATCH (d:Doc {title: 't'}) RETURN d.emb AS e")
        .await?;
    let v = res.rows()[0].value("e").cloned().unwrap_or(Value::Null);
    let emb: Vec<f64> = serde_json::from_value(v.into()).unwrap_or_default();
    assert_eq!(emb, vec![3.0; DIM], "fork row embedded");
    assert_eq!(count_docs(&db).await?, 0, "primary unaffected");
    Ok(())
}

// ─────────────────────────── every label embeds (S1) ───────────────────────────

/// A `:Chunk:Doc` vertex is embedded for `Doc`, which declares the config,
/// though `Chunk` comes first, on Cypher (eager and deferred), on SET, and
/// on `bulk_insert_vertices_labeled`.
#[tokio::test]
async fn multi_label_vertex_embeds_non_first_label() -> Result<()> {
    for defer in [false, true] {
        let counters = Counters::default();
        let config = UniConfig {
            defer_embeddings: defer,
            ..UniConfig::default()
        };
        let db = open_db(&counters, true, None, false, config).await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Chunk:Doc {title: 'cy', content: 'a b c'})")
            .await?;
        tx.bulk_insert_vertices_labeled(&["Chunk", "Doc"], vec![doc("bk", "a b")])
            .await?;
        tx.commit().await?;
        db.flush().await?;
        assert_eq!(
            read_emb(&db, "cy").await?,
            vec![3.0; DIM],
            "Cypher CREATE, defer {defer}"
        );
        assert_eq!(
            read_emb(&db, "bk").await?,
            vec![2.0; DIM],
            "bulk_insert_vertices_labeled, defer {defer}"
        );

        let tx = db.session().tx().await?;
        tx.execute("MATCH (d:Doc {title: 'cy'}) SET d.content = 'a'")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        assert_eq!(
            read_emb(&db, "cy").await?,
            vec![1.0; DIM],
            "SET re-embeds, defer {defer}"
        );
    }
    Ok(())
}

// ─────────────────────────── dimension check (S2) ───────────────────────────

#[tokio::test]
async fn bulk_writer_rejects_wrong_dims_without_constraint_validation() -> Result<()> {
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let mut row = doc("t", "a b");
    row.insert("emb".to_string(), Value::Vector(vec![1.0; DIM + 1]));
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().validate_constraints(false).build()?;
    let err = bulk
        .insert_vertices("Doc", vec![row])
        .await
        .expect_err("a wrong-length vector is a type error");
    assert!(
        format!("{err:#}").contains("dimension"),
        "unexpected error: {err:#}"
    );
    Ok(())
}

// ─────────────────────────── declared form and content UID (S3) ───────────────────────────

/// The same row written by Cypher and by each non-Cypher path has the same
/// stored content UID: a float list in a vector column is stored as a
/// `Vector`, an integer in a float column as a float.
#[tokio::test]
async fn non_cypher_writes_store_declared_form_uid_matches_cypher() -> Result<()> {
    // `explicit`: `emb` supplied as a float list, `score` as an integer.
    // Otherwise `emb` is auto-embedded.
    for explicit in [true, false] {
        let row = |title: &str| {
            let mut r = doc(title, "a b c");
            if explicit {
                r.insert("emb".to_string(), Value::List(vec![Value::Float(0.5); DIM]));
                r.insert("score".to_string(), Value::Int(7));
            }
            r
        };
        let counters = Counters::default();
        let cypher = open_db(&counters, true, None, false, UniConfig::default()).await?;
        let tx = cypher.session().tx().await?;
        let stmt = if explicit {
            "CREATE (:Doc {title: 'x', content: 'a b c', emb: [0.5, 0.5, 0.5, 0.5], score: 7})"
        } else {
            "CREATE (:Doc {title: 'x', content: 'a b c'})"
        };
        tx.execute(stmt).await?;
        tx.commit().await?;
        let expected = stored_uids(&cypher).await?["x"].clone();

        let other = open_db(&counters, true, None, false, UniConfig::default()).await?;
        let tx = other.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("Doc", vec![row("x")]).await?;
        bulk.commit().await?;
        let mut appender = tx.appender("Doc").build()?;
        appender.append(row("x")).await?;
        appender.finish().await?;
        tx.commit().await?;
        let tx = other.session().tx().await?;
        tx.bulk_insert_vertices("Doc", vec![row("x")]).await?;
        tx.commit().await?;

        // Three rows titled `x`; `stored_uids` keeps the last one scanned,
        // so check each table row instead.
        other.flush().await?;
        let batches = other
            .storage()
            .head_backend()
            .scan(ScanRequest::all(vertex_table_name("Doc")))
            .await?;
        let mut seen = 0;
        for batch in batches {
            let uids = batch
                .column_by_name("_uid")
                .and_then(|c| c.as_any().downcast_ref::<FixedSizeBinaryArray>().cloned())
                .expect("_uid column");
            for i in 0..batch.num_rows() {
                assert_eq!(
                    uids.value(i),
                    expected.as_slice(),
                    "row {seen} (explicit {explicit}) differs from the Cypher row's UID"
                );
                seen += 1;
            }
        }
        assert_eq!(
            seen, 3,
            "bulk writer, appender and bulk_insert_vertices rows"
        );
    }
    Ok(())
}

/// A vertex bulk-loaded on primary is found by fork promote: only the fork's
/// new vertex and edge are promoted. Covers the bulk writer (which never
/// registered its rows' UIDs, so promote took them for absent) and
/// `bulk_insert_vertices`, each with a float-list vector and with an
/// auto-embedded one.
#[tokio::test(flavor = "multi_thread")]
async fn promote_matches_bulk_loaded_vertices_on_primary() -> Result<()> {
    for (bulk_writer, explicit) in [(true, true), (true, false), (false, true), (false, false)] {
        promote_after_bulk_load(bulk_writer, explicit).await?;
    }
    Ok(())
}

async fn promote_after_bulk_load(bulk_writer: bool, explicit: bool) -> Result<()> {
    use uni_db::api::fork_diff::PromotePattern;
    let what = format!("bulk writer {bulk_writer}, explicit vector {explicit}");
    let counters = Counters::default();
    let db = open_db(&counters, true, None, false, UniConfig::default()).await?;
    let mut row = doc("a", "x y");
    if explicit {
        row.insert(
            "emb".to_string(),
            Value::List(vec![Value::Float(0.25); DIM]),
        );
    }
    let tx = db.session().tx().await?;
    if bulk_writer {
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("Doc", vec![row]).await?;
        bulk.commit().await?;
    } else {
        tx.bulk_insert_vertices("Doc", vec![row]).await?;
    }
    tx.commit().await?;
    db.flush().await?;
    {
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute(
            "MATCH (a:Doc {title: 'a'}) \
             CREATE (a)-[:CITES]->(:Doc {title: 'b', content: 'z'})",
        )
        .await?;
        tx.commit().await?;
    }
    let report = db
        .promote_from_fork(
            "f",
            &[
                PromotePattern::label("Doc"),
                PromotePattern::edge_type("CITES"),
            ],
        )
        .await?;
    assert_eq!(report.vertices_inserted, 1, "{what}");
    assert_eq!(report.edges_inserted, 1, "{what}");
    assert_eq!(report.edges_skipped_no_endpoint, 0, "{what}");
    assert_eq!(count_docs(&db).await?, 2, "{what}");
    Ok(())
}

// ─────────────────────────── CRDT values on the bulk writer (S4) ───────────────────────────

async fn crdt_db() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Doc")
        .property("title", DataType::String)
        .property_nullable("hits", DataType::Crdt(CrdtType::GCounter))
        .apply()
        .await?;
    Ok(db)
}

fn gcounter_json() -> serde_json::Value {
    let mut gc = uni_crdt::GCounter::new();
    gc.increment("actor", 3);
    serde_json::to_value(uni_crdt::Crdt::GCounter(gc)).expect("serializes")
}

fn crdt_row(title: &str, hits: Value) -> HashMap<String, Value> {
    HashMap::from([
        ("title".to_string(), Value::String(title.to_string())),
        ("hits".to_string(), hits),
    ])
}

/// The bulk writer refuses a CRDT payload that does not decode, or is
/// another variant, at the insert, as every other write path does.
#[tokio::test]
async fn bulk_writer_refuses_invalid_crdt_values() -> Result<()> {
    let mut gset = uni_crdt::GSet::new();
    gset.add("x".to_string());
    let wrong_variant: Value = serde_json::to_value(uni_crdt::Crdt::GSet(gset))
        .expect("serializes")
        .into();
    let cases = [
        ("not json", Value::String("not a crdt".to_string())),
        ("wrong variant", wrong_variant),
        ("not a crdt", Value::Int(3)),
    ];
    for (what, value) in cases {
        let db = crdt_db().await?;
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        let result = bulk
            .insert_vertices("Doc", vec![crdt_row("t", value)])
            .await;
        assert!(result.is_err(), "{what}: the bulk writer accepted it");
    }
    Ok(())
}

/// A CRDT given as JSON text is stored in its declared form: same value and
/// same content UID as the map form.
#[tokio::test]
async fn bulk_writer_canonicalizes_crdt_values() -> Result<()> {
    let db = crdt_db().await?;
    let json = gcounter_json();
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices(
        "Doc",
        vec![
            crdt_row("text", Value::String(json.to_string())),
            crdt_row("map", json.clone().into()),
        ],
    )
    .await?;
    bulk.commit().await?;
    tx.commit().await?;
    // Same content except the title: compare the UIDs of two databases.
    let other = crdt_db().await?;
    let tx = other.session().tx().await?;
    tx.execute_with("CREATE (:Doc {title: 'text', hits: $h})")
        .param("h", Value::String(json.to_string()))
        .run()
        .await?;
    tx.commit().await?;
    let bulk_uids = stored_uids(&db).await?;
    let cypher_uids = stored_uids(&other).await?;
    assert_eq!(
        bulk_uids["text"], cypher_uids["text"],
        "a bulk-loaded CRDT has the Cypher row's content UID"
    );
    Ok(())
}

// ─────────────────────────── per-kind index deferral (S5) ───────────────────────────

/// A database with a vector index and a scalar index on `Doc`, and a rebuild
/// worker that does not run again during the test.
///
/// The worker starts on the first scheduled rebuild and its first tick fires
/// at once, so a rebuild scheduled then could finish before the test reads
/// the index status. A throwaway deferred load into `Warm` starts the worker
/// first; its next tick is an hour away, so a later deferred index stays
/// `Stale`.
async fn index_db() -> Result<Uni> {
    let mut config = UniConfig::default();
    config.index_rebuild.worker_check_interval = std::time::Duration::from_secs(3600);
    let db = Uni::temporary().config(config).build().await?;
    db.schema()
        .label("Warm")
        .property("k", DataType::Int64)
        .done()
        .label("Doc")
        .property("title", DataType::String)
        .property_nullable("emb", DataType::Vector { dimensions: DIM })
        .index(
            "emb",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: None,
            }),
        )
        .index("title", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().async_indexes(true).build()?;
    bulk.insert_vertices(
        "Warm",
        vec![HashMap::from([("k".to_string(), Value::Int(1))])],
    )
    .await?;
    let stats = bulk.commit().await?;
    tx.commit().await?;
    anyhow::ensure!(stats.indexes_pending, "the warm-up load starts the worker");
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    Ok(db)
}

/// `(vector index status, scalar index status)` of `Doc`.
fn statuses(db: &Uni) -> (IndexStatus, IndexStatus) {
    let mut vector = None;
    let mut scalar = None;
    for idx in db.indexes().list(Some("Doc")) {
        match &idx {
            IndexDefinition::Vector(_) => vector = Some(idx.metadata().status.clone()),
            IndexDefinition::Scalar(_) => scalar = Some(idx.metadata().status.clone()),
            _ => {}
        }
    }
    (vector.expect("vector index"), scalar.expect("scalar index"))
}

fn vec_rows(n: usize) -> Vec<HashMap<String, Value>> {
    (0..n)
        .map(|i| {
            HashMap::from([
                ("title".to_string(), Value::String(format!("t{i}"))),
                ("emb".to_string(), Value::Vector(vec![i as f32 + 1.0; DIM])),
            ])
        })
        .collect()
}

/// Each defer flag defers exactly its kind, with or without `async_indexes`:
/// a deferred kind is scheduled (`Stale` at commit), the other is built at
/// commit (`Online`).
#[tokio::test(flavor = "multi_thread")]
async fn bulk_defer_flags_defer_exactly_their_kind() -> Result<()> {
    // (async_indexes, defer_vector, defer_scalar, vector deferred, scalar deferred)
    let cases: [(bool, Option<bool>, Option<bool>, bool, bool); 6] = [
        (false, Some(true), None, true, false),
        (false, None, Some(true), false, true),
        (false, None, None, false, false),
        (true, Some(false), None, false, true),
        (true, None, Some(false), true, false),
        (true, None, None, true, true),
    ];
    for (async_indexes, defer_vector, defer_scalar, vector_deferred, scalar_deferred) in cases {
        let what = format!(
            "async {async_indexes}, defer_vector {defer_vector:?}, defer_scalar {defer_scalar:?}"
        );
        let db = index_db().await?;
        let tx = db.session().tx().await?;
        let mut builder = tx.bulk_writer().async_indexes(async_indexes);
        if let Some(d) = defer_vector {
            builder = builder.defer_vector_indexes(d);
        }
        if let Some(d) = defer_scalar {
            builder = builder.defer_scalar_indexes(d);
        }
        let mut bulk = builder.build()?;
        bulk.insert_vertices("Doc", vec_rows(20)).await?;
        let stats = bulk.commit().await?;
        tx.commit().await?;

        let (vector, scalar) = statuses(&db);
        let expect = |deferred: bool| {
            if deferred {
                IndexStatus::Stale
            } else {
                IndexStatus::Online
            }
        };
        assert_eq!(vector, expect(vector_deferred), "{what}: vector index");
        assert_eq!(scalar, expect(scalar_deferred), "{what}: scalar index");
        assert_eq!(
            stats.indexes_pending,
            vector_deferred || scalar_deferred,
            "{what}: indexes_pending"
        );
        assert_eq!(
            stats.index_task_ids.is_empty(),
            !(vector_deferred || scalar_deferred),
            "{what}: task ids"
        );
    }
    Ok(())
}

/// The appender's `defer_vector_indexes(true)` defers the vector index.
#[tokio::test(flavor = "multi_thread")]
async fn appender_defer_vector_indexes_defers_the_vector_index() -> Result<()> {
    let db = index_db().await?;
    let tx = db.session().tx().await?;
    let mut appender = tx.appender("Doc").defer_vector_indexes(true).build()?;
    for row in vec_rows(10) {
        appender.append(row).await?;
    }
    let stats = appender.finish().await?;
    tx.commit().await?;
    assert_eq!(statuses(&db), (IndexStatus::Stale, IndexStatus::Online));
    assert!(stats.indexes_pending);
    Ok(())
}
