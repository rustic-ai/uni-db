// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Search and `similar_to` options are honoured or refused, never dropped.
//!
//! Every option map in this area is read through `uni_common::options::OptionMap`:
//! the chosen method (or the configured arm) selects the keys it reads, and a
//! key nobody read is refused as `UniError::InvalidArgument` naming the key.
//! Inputs that used to be accepted and ignored (weights under the default
//! fusion, `k`, unknown methods, ANN knobs on `uni.search`, rerankers on
//! multi-vector and sparse queries, ...) are covered here, together with the
//! inputs that are now honoured instead (two-way `weights`, the configured
//! arms deciding two- vs three-way fusion, `reranker` on multi-vector and
//! sparse queries).

use std::collections::HashMap;

use uni_db::{
    DataType, IndexType, QueryResult, Uni, UniError, Value, VectorAlgo, VectorIndexCfg,
    VectorMetric,
};

const VOCAB: usize = 1000;

fn sv(indices: Vec<u32>, values: Vec<f32>) -> Value {
    Value::SparseVector { indices, values }
}

fn qvec(x: f64, y: f64) -> Value {
    Value::List(vec![Value::Float(x), Value::Float(y)])
}

/// `Doc` with a flat cosine `embedding` index, a full-text `content` index, a
/// sparse `emb` index and two multi-vector properties (`tokens`, `tokens2`).
///
/// | title | embedding  | content              | emb (sparse)  | tokens       | tokens2      |
/// |-------|------------|----------------------|---------------|--------------|--------------|
/// | dense | [1.0, 0.0] | a quiet meadow       | {1:1, 5:1}    | {e0}         | {e1}         |
/// | text  | [0.0, 1.0] | zebra zebra stripes  | {1:1}         | {e0, e1}     | {e0}         |
async fn setup() -> anyhow::Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Doc")
        .property("title", DataType::String)
        .property("content", DataType::String)
        .property("embedding", DataType::Vector { dimensions: 2 })
        .index(
            "embedding",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: None,
            }),
        )
        .property("emb", DataType::SparseVector { dimensions: VOCAB })
        .index("emb", IndexType::sparse(VOCAB))
        .property(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .property(
            "tokens2",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .apply()
        .await?;

    let tx = db.session().tx().await?;
    tx.execute_with(
        "CREATE (:Doc {title: 'dense', content: 'a quiet meadow', embedding: [1.0, 0.0], \
         emb: $e, tokens: [[1.0, 0.0]], tokens2: [[0.0, 1.0]]})",
    )
    .param("e", sv(vec![1, 5], vec![1.0, 1.0]))
    .run()
    .await?;
    tx.execute_with(
        "CREATE (:Doc {title: 'text', content: 'zebra zebra stripes', embedding: [0.0, 1.0], \
         emb: $e, tokens: [[1.0, 0.0], [0.0, 1.0]], tokens2: [[1.0, 0.0]]})",
    )
    .param("e", sv(vec![1], vec![1.0]))
    .run()
    .await?;
    tx.commit().await?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.content]")
        .await?;
    tx.commit().await?;

    db.flush().await?;
    db.indexes().rebuild("Doc", false).await?;
    Ok(db)
}

async fn run(db: &Uni, cypher: &str) -> Result<QueryResult, UniError> {
    db.session()
        .query_with(cypher)
        .param("qvec", qvec(1.0, 0.0))
        .param("sq", sv(vec![1, 5], vec![1.0, 1.0]))
        .param("nohit", sv(vec![900], vec![1.0]))
        .fetch_all()
        .await
}

/// Runs `cypher`, asserts it is refused as `InvalidArgument` for `arg`, and
/// that the message holds every fragment in `needles`.
async fn assert_refused(db: &Uni, cypher: &str, arg: &str, needles: &[&str]) {
    match run(db, cypher).await {
        Err(UniError::InvalidArgument { arg: got, message }) => {
            assert_eq!(got, arg, "{cypher}: wrong arg; message: {message}");
            for n in needles {
                assert!(
                    message.contains(n),
                    "{cypher}: message lacks {n:?}: {message}"
                );
            }
        }
        Err(other) => panic!("{cypher}: expected InvalidArgument, got {other:?}"),
        Ok(r) => panic!("{cypher}: expected a refusal, got {} rows", r.len()),
    }
}

fn title_scores(r: &QueryResult) -> Vec<(String, f64)> {
    r.rows()
        .iter()
        .map(|row| {
            (
                row.get::<String>("title").unwrap(),
                row.get::<f64>("score").unwrap(),
            )
        })
        .collect()
}

fn titles(r: &QueryResult) -> Vec<String> {
    r.rows()
        .iter()
        .map(|row| row.get::<String>("title").unwrap())
        .collect()
}

// ── similar_to ───────────────────────────────────────────────────────────────

const SIM_TWO: &str = "MATCH (d:Doc {title: 'dense'}) \
     RETURN similar_to([d.embedding, d.content], [[1.0, 0.0], 'meadow'], OPTS) AS s";

fn sim_two(opts: &str) -> String {
    SIM_TWO.replace("OPTS", opts)
}

#[tokio::test]
async fn similar_to_weights_without_weighted_method_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &sim_two("{weights: [0.9, 0.1]}"),
        "similar_to",
        &["weights", "method 'weighted'"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn similar_to_k_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(&db, &sim_two("{k: 30}"), "similar_to", &["'k'"]).await;
    // Also on a single source, where no fusion runs at all.
    assert_refused(
        &db,
        "MATCH (d:Doc) RETURN similar_to(d.embedding, [1.0, 0.0], {k: 30}) AS s",
        "similar_to",
        &["'k'"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn similar_to_unknown_key_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &sim_two("{metod: 'weighted'}"),
        "similar_to",
        &["unknown option 'metod'", "method"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn similar_to_weighted_without_weights_refused_single_source() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        "MATCH (d:Doc) RETURN similar_to(d.embedding, [1.0, 0.0], {method: 'weighted'}) AS s",
        "similar_to",
        &["weights", "required"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn similar_to_weight_errors_are_invalid_argument() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &sim_two("{method: 'weighted', weights: [0.5, 0.2]}"),
        "similar_to",
        &["weights", "sum to 1.0"],
    )
    .await;
    assert_refused(
        &db,
        &sim_two("{method: 'weighted', weights: [1.0]}"),
        "similar_to",
        &["weights", "2 sources"],
    )
    .await;
    Ok(())
}

/// The evaluators that score `similar_to` without `ExprCompiler` (constant
/// expressions, Locy's in-memory evaluator) read the options too.
#[tokio::test]
async fn similar_to_options_checked_by_every_evaluator() -> anyhow::Result<()> {
    let db = setup().await?;
    // Constant arguments.
    assert_refused(
        &db,
        "RETURN similar_to([1.0, 0.0], [1.0, 0.0], {method: 'bogus'}) AS s",
        "similar_to",
        &["method", "bogus"],
    )
    .await;
    assert_refused(
        &db,
        "RETURN similar_to([1.0, 0.0], [1.0, 0.0], {k: 3}) AS s",
        "similar_to",
        &["'k'"],
    )
    .await;
    match run(&db, "RETURN similar_to([1.0, 0.0], [1.0, 0.0], {}, 4) AS s").await {
        Err(e) => assert!(e.to_string().contains("2 or 3 arguments"), "{e}"),
        Ok(_) => panic!("a fourth similar_to argument must be refused"),
    }

    // Locy ALONG runs in the in-memory evaluator.
    let along = "CREATE RULE r AS MATCH (a:Doc) \
                 ALONG s = similar_to(a.embedding, [1.0, 0.0], {method: 'bogus'}) \
                 YIELD KEY a, s";
    match db.session().locy(along).await {
        Err(UniError::InvalidArgument { arg, message }) => {
            assert_eq!(arg, "similar_to", "{message}");
            assert!(message.contains("bogus"), "{message}");
        }
        Err(other) => panic!("expected InvalidArgument, got {other:?}"),
        Ok(_) => panic!("Locy ALONG accepted an invalid similar_to method"),
    }
    let where_clause = "CREATE RULE r AS MATCH (a:Doc) \
                        WHERE similar_to(a.embedding, [1.0, 0.0], {weights: [1.0]}) > 0.5 \
                        YIELD KEY a";
    match db.session().locy(where_clause).await {
        Err(UniError::InvalidArgument { arg, message }) => {
            assert_eq!(arg, "similar_to", "{message}");
            assert!(message.contains("weights"), "{message}");
        }
        Err(other) => panic!("expected InvalidArgument, got {other:?}"),
        Ok(_) => panic!("Locy WHERE accepted weights without method 'weighted'"),
    }
    Ok(())
}

// ── uni.search ───────────────────────────────────────────────────────────────

const TWO_WAY: &str = "CALL uni.search('Doc', {vector: 'embedding', fts: 'content'}, 'zebra', \
     $qvec, 5, null, OPTS) YIELD node, score RETURN node.title AS title, score";

const THREE_WAY: &str = "CALL uni.search('Doc', {vector: 'embedding', fts: 'content', \
     sparse: 'emb'}, 'zebra', $qvec, 5, null, OPTS) YIELD node, score \
     RETURN node.title AS title, score";

fn two_way(opts: &str) -> String {
    TWO_WAY.replace("OPTS", opts)
}

fn three_way(opts: &str) -> String {
    THREE_WAY.replace("OPTS", opts)
}

#[tokio::test]
async fn search_weights_without_method_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &three_way("{weights: [0.4, 0.2, 0.4], sparse_query: $sq}"),
        "uni.search",
        &["weights", "applies only to"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn search_unknown_method_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &two_way("{method: 'weigthed'}"),
        "uni.search",
        &["method", "weigthed", "'rrf'"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn search_keys_outside_the_method_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(&db, &two_way("{alpha: 0.7}"), "uni.search", &["alpha"]).await;
    assert_refused(
        &db,
        &two_way("{method: 'weighted', rrf_k: 10}"),
        "uni.search",
        &["rrf_k"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{method: 'weighted', alpha: 0.7, weights: [0.7, 0.3]}"),
        "uni.search",
        &["alpha", "weights"],
    )
    .await;
    // `alpha` is the two-way knob: refused once a sparse arm is configured.
    assert_refused(
        &db,
        &three_way("{method: 'weighted', alpha: 0.7, sparse_query: $sq}"),
        "uni.search",
        &["alpha"],
    )
    .await;
    // `fts_k` is a uni.fts.query / similar_to option.
    assert_refused(&db, &two_way("{fts_k: 2.0}"), "uni.search", &["fts_k"]).await;
    Ok(())
}

#[tokio::test]
async fn search_weights_shape_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &three_way("{method: 'weighted', weights: [0.5, 0.5], sparse_query: $sq}"),
        "uni.search",
        &["weights", "3"],
    )
    .await;
    assert_refused(
        &db,
        &three_way("{method: 'dbsf', weights: [0.5, 'x', 0.3], sparse_query: $sq}"),
        "uni.search",
        &["weights"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{method: 'weighted', weights: [0.4, 0.3, 0.3]}"),
        "uni.search",
        &["weights", "2"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{method: 'relative_score', weights: [0.0, 0.0]}"),
        "uni.search",
        &["weights"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{method: 'weighted', weights: [-0.5, 1.5]}"),
        "uni.search",
        &["weights"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn search_two_way_weights_honoured() -> anyhow::Result<()> {
    let db = setup().await?;
    let by_weights =
        title_scores(&run(&db, &two_way("{method: 'weighted', weights: [0.7, 0.3]}")).await?);
    let by_alpha = title_scores(&run(&db, &two_way("{method: 'weighted', alpha: 0.7}")).await?);
    let half = title_scores(&run(&db, &two_way("{method: 'weighted', alpha: 0.5}")).await?);
    assert_eq!(by_weights.len(), 2, "{by_weights:?}");
    assert_eq!(by_weights.len(), by_alpha.len());
    for ((tw, sw), (ta, sa)) in by_weights.iter().zip(&by_alpha) {
        assert_eq!(tw, ta, "{by_weights:?} vs {by_alpha:?}");
        assert!((sw - sa).abs() < 1e-6, "{by_weights:?} vs {by_alpha:?}");
    }
    assert_eq!(by_weights[0].0, "dense", "{by_weights:?}");
    assert!(
        (by_weights[0].1 - half[0].1).abs() > 1e-3,
        "weights [0.7, 0.3] must differ from alpha 0.5: {by_weights:?} vs {half:?}"
    );
    // Weights need not sum to 1: [7, 3] is the same split.
    let unnormalized =
        title_scores(&run(&db, &two_way("{method: 'weighted', weights: [7, 3]}")).await?);
    assert!((unnormalized[0].1 - by_alpha[0].1).abs() < 1e-6);
    Ok(())
}

/// A sparse arm that returns no hits must not turn three-way weighted fusion
/// into the two-way path: the configured arms decide, not the hits.
#[tokio::test]
async fn search_weighted_three_way_independent_of_sparse_hits() -> anyhow::Result<()> {
    let db = setup().await?;
    let rows = title_scores(
        &run(
            &db,
            &three_way("{method: 'weighted', weights: [1.0, 0.0, 0.0], sparse_query: $nohit}"),
        )
        .await?,
    );
    assert_eq!(rows[0].0, "dense", "{rows:?}");
    let text = rows.iter().find(|(t, _)| t == "text").expect("text row");
    assert!(
        rows[0].1 > text.1 + 0.5,
        "dense-only weights must separate the rows: {rows:?}"
    );
    Ok(())
}

#[tokio::test]
async fn search_properties_and_arm_inputs_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    // A misspelled arm used to drop that arm silently.
    assert_refused(
        &db,
        "CALL uni.search('Doc', {vectors: 'embedding', fts: 'content'}, 'zebra', $qvec, 5) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["vectors"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.search('Doc', {}, 'zebra', $qvec, 5) YIELD node RETURN node.title AS title",
        "uni.search",
        &["at least one"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.search('Doc', {fts: 'content'}, 'zebra', $qvec, 5) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["query_vector", "vector"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.search('Doc', {vector: 'embedding', fts: 'content'}, 'zebra', [1.0, 'x'], 5) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["query_vector"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{sparse_query: $sq}"),
        "uni.search",
        &["sparse_query", "sparse"],
    )
    .await;
    assert_refused(&db, &three_way("{}"), "uni.search", &["sparse_query"]).await;
    assert_refused(&db, &two_way("'rrf'"), "uni.search", &["map"]).await;
    Ok(())
}

#[tokio::test]
async fn search_over_fetch_below_one_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &two_way("{over_fetch: 0}"),
        "uni.search",
        &["over_fetch"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{over_fetch: 0.5}"),
        "uni.search",
        &["over_fetch"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn search_ann_knobs_need_a_vector_arm() -> anyhow::Result<()> {
    let db = setup().await?;
    // Accepted with a vector arm (the recall effect is covered by
    // `dense_index::hybrid_hnsw_ef_search_raises_recall`).
    run(
        &db,
        &two_way("{ef_search: 64, nprobes: 4, refine_factor: 2}"),
    )
    .await?;
    assert_refused(
        &db,
        "CALL uni.search('Doc', {fts: 'content'}, 'zebra', null, 5, null, {ef_search: 64}) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["ef_search"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{ef: 32, ef_search: 64}"),
        "uni.search",
        &["ef"],
    )
    .await;
    assert_refused(&db, &two_way("{nprobes: -1}"), "uni.search", &["nprobes"]).await;
    Ok(())
}

#[tokio::test]
async fn reranker_keys_without_their_trigger_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &two_way("{reranker_k: 10}"),
        "uni.search",
        &["reranker_k", "reranker"],
    )
    .await;
    assert_refused(
        &db,
        &two_way(
            "{reranker: 'maxsim', reranker_property: 'tokens', maxsim_query: [[1.0, 0.0]], \
                  maxsim_metric: 'cosin'}",
        ),
        "uni.search",
        &["maxsim_metric", "cosin"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{maxsim_query: [[1.0, 0.0]]}"),
        "uni.search",
        &["maxsim_query"],
    )
    .await;
    assert_refused(
        &db,
        &two_way(
            "{reranker: 'maxsim', reranker_property: 'tokens', maxsim_query: [[1.0, 0.0]], \
                  reranker_query: 'zebra'}",
        ),
        "uni.search",
        &["reranker_query"],
    )
    .await;
    assert_refused(
        &db,
        &two_way("{reranker: 'maxsim', reranker_property: 'tokens'}"),
        "uni.search",
        &["maxsim_query"],
    )
    .await;
    assert_refused(&db, &two_way("{reranker: 7}"), "uni.search", &["reranker"]).await;
    assert_refused(
        &db,
        &two_way(
            "{reranker: 'maxsim', reranker_property: 'tokens', maxsim_query: [[1.0, 0.0]], \
                  reranker_k: 1}",
        ),
        "uni.search",
        &["reranker_k"],
    )
    .await;
    Ok(())
}

// ── uni.vector.query / uni.sparse.query / uni.fts.query ──────────────────────

#[tokio::test]
async fn vector_query_unknown_key_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        "CALL uni.vector.query('Doc', 'embedding', [1.0, 0.0], 2, null, null, {efsearch: 64}) \
         YIELD node RETURN node.title AS title",
        "uni.vector.query",
        &["efsearch", "ef_search"],
    )
    .await;
    // over_fetch is read on the multi-vector path only.
    assert_refused(
        &db,
        "CALL uni.vector.query('Doc', 'embedding', [1.0, 0.0], 2, null, null, {over_fetch: 3}) \
         YIELD node RETURN node.title AS title",
        "uni.vector.query",
        &["over_fetch"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn fts_query_options_checked() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        "CALL uni.fts.query('Doc', 'content', 'zebra', 2, null, null, {nprobes: 4}) \
         YIELD node RETURN node.title AS title",
        "uni.fts.query",
        &["nprobes"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.fts.query('Doc', 'content', 'zebra', 2, null, null, {fts_k: 0}) \
         YIELD node RETURN node.title AS title",
        "uni.fts.query",
        &["fts_k"],
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn sparse_query_options_checked() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        "CALL uni.sparse.query('Doc', 'emb', $sq, 2, null, null, {over_fetch: 0.5}) \
         YIELD node RETURN node.title AS title",
        "uni.sparse.query",
        &["over_fetch"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.sparse.query('Doc', 'emb', $sq, 2, null, null, {ef_search: 8}) \
         YIELD node RETURN node.title AS title",
        "uni.sparse.query",
        &["ef_search"],
    )
    .await;
    Ok(())
}

/// `reranker` on a multi-vector `uni.vector.query` reranks the first-stage
/// MaxSim candidates (it used to be dropped).
///
/// First stage against query tokens `{e1}`: only `text` holds e1 in `tokens`
/// → `text` first. MaxSim rerank over `tokens2` with `{e1}`: only `dense`
/// holds e1 there → `dense` first.
#[tokio::test]
async fn vector_query_multivector_reranker_honoured() -> anyhow::Result<()> {
    let db = setup().await?;
    let plain = run(
        &db,
        "CALL uni.vector.query('Doc', 'tokens', [[0.0, 1.0]], 2) \
         YIELD node, score RETURN node.title AS title, score",
    )
    .await?;
    assert_eq!(titles(&plain), vec!["text", "dense"], "first stage");
    let reranked = run(
        &db,
        "CALL uni.vector.query('Doc', 'tokens', [[0.0, 1.0]], 2, null, null, \
         {reranker: 'maxsim', reranker_property: 'tokens2', maxsim_query: [[0.0, 1.0]]}) \
         YIELD node, rerank_score RETURN node.title AS title, rerank_score",
    )
    .await?;
    assert_eq!(titles(&reranked), vec!["dense", "text"], "reranked");
    let top = reranked.rows()[0].get::<f64>("rerank_score")?;
    assert!((top - 1.0).abs() < 1e-5, "{top}");
    Ok(())
}

/// `reranker` on `uni.sparse.query` reranks the sparse candidates.
///
/// Sparse stage with `{1:1, 5:1}`: `dense` dots 2, `text` dots 1 → `dense`
/// first. MaxSim over `tokens` with `{e1}`: only `text` holds e1 → `text` first.
#[tokio::test]
async fn sparse_query_reranker_honoured() -> anyhow::Result<()> {
    let db = setup().await?;
    let plain = run(
        &db,
        "CALL uni.sparse.query('Doc', 'emb', $sq, 2) YIELD node RETURN node.title AS title",
    )
    .await?;
    assert_eq!(titles(&plain), vec!["dense", "text"], "first stage");
    let reranked = run(
        &db,
        "CALL uni.sparse.query('Doc', 'emb', $sq, 2, null, null, \
         {reranker: 'maxsim', reranker_property: 'tokens', maxsim_query: [[0.0, 1.0]]}) \
         YIELD node, rerank_score RETURN node.title AS title, rerank_score",
    )
    .await?;
    assert_eq!(titles(&reranked), vec!["text", "dense"], "reranked");
    Ok(())
}

/// Every refusal names the procedure as the argument, so callers can match on
/// `InvalidArgument { arg }` without parsing the text.
#[tokio::test]
async fn refusals_name_the_procedure() -> anyhow::Result<()> {
    let db = setup().await?;
    let cases: HashMap<&str, &str> = [
        (
            "uni.vector.query",
            "CALL uni.vector.query('Doc', 'embedding', [1.0, 0.0], 2, null, null, {x: 1}) \
             YIELD node RETURN node",
        ),
        (
            "uni.fts.query",
            "CALL uni.fts.query('Doc', 'content', 'zebra', 2, null, null, {x: 1}) \
             YIELD node RETURN node",
        ),
        (
            "uni.sparse.query",
            "CALL uni.sparse.query('Doc', 'emb', $sq, 2, null, null, {x: 1}) \
             YIELD node RETURN node",
        ),
        (
            "uni.search",
            "CALL uni.search('Doc', 'content', 'zebra', null, 2, null, {x: 1}) \
             YIELD node RETURN node",
        ),
    ]
    .into_iter()
    .collect();
    for (arg, cypher) in cases {
        assert_refused(&db, cypher, arg, &["unknown option 'x'"]).await;
    }
    Ok(())
}

// ── positional arguments and unused inputs ──────────────────────────────────

/// A positional argument of the declared type that the procedure refuses
/// (a negative `k`) is the caller's mistake: `InvalidArgument` naming the
/// procedure and the argument.
#[tokio::test]
async fn positional_argument_errors_are_invalid_argument() -> anyhow::Result<()> {
    let db = setup().await?;
    // A value of the declared type that the procedure does not accept is the
    // procedure's own refusal.
    assert_refused(
        &db,
        "CALL uni.search('Doc', 'content', 'zebra', null, -1) YIELD node RETURN node",
        "uni.search",
        &["k"],
    )
    .await;
    Ok(())
}

/// A literal whose type never converts to the type the procedure declares
/// for the argument is refused at planning under the plugin-boundary
/// contract (`SyntaxError: InvalidArgumentType`, a `Parse` error naming the
/// procedure and the argument), as for every plugin procedure; a value of a
/// convertible type the declared type cannot represent exactly is refused
/// when it arrives (`TypeError: InvalidArgumentValue`, a `Type` error).
#[tokio::test]
async fn positional_argument_types_follow_the_plugin_boundary_contract() -> anyhow::Result<()> {
    let db = setup().await?;
    for (cypher, needle) in [
        (
            "CALL uni.search('Doc', 'content', 'zebra', null, 'two') YIELD node RETURN node",
            "(`k`)",
        ),
        (
            "CALL uni.search('Doc', 'content', 7, null, 2) YIELD node RETURN node",
            "(`query_text`)",
        ),
        (
            "CALL uni.fts.query(7, 'content', 'zebra', 2) YIELD node RETURN node",
            "(`label`)",
        ),
    ] {
        match run(&db, cypher).await {
            Err(UniError::Parse { message, .. }) => assert!(
                message.contains("InvalidArgumentType") && message.contains(needle),
                "{cypher}: {message}"
            ),
            other => panic!("{cypher}: expected a Parse refusal naming {needle}, got {other:?}"),
        }
    }
    let cypher =
        "CALL uni.vector.query('Doc', 'embedding', [1.0, 0.0], 2.5) YIELD node RETURN node";
    match run(&db, cypher).await {
        Err(UniError::Type { expected, .. }) => assert!(
            expected.contains("InvalidArgumentValue") && expected.contains("`k`"),
            "{cypher}: {expected}"
        ),
        other => panic!("{cypher}: expected a Type refusal naming `k`, got {other:?}"),
    }
    Ok(())
}

/// `query_text` is read by the fts arm, by auto-embedding a missing
/// `query_vector`, and by a cross-encoder reranker without `reranker_query`.
/// With none of them it would be dropped, so it is refused unless null.
#[tokio::test]
async fn search_unused_query_text_refused() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        "CALL uni.search('Doc', {vector: 'embedding'}, 'zebra', $qvec, 2) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["query_text", "null"],
    )
    .await;
    // MaxSim scores against `maxsim_query`, not the text.
    assert_refused(
        &db,
        "CALL uni.search('Doc', {vector: 'embedding'}, 'zebra', $qvec, 2, null, \
         {reranker: 'maxsim', reranker_property: 'tokens', maxsim_query: [[1.0, 0.0]]}) \
         YIELD node RETURN node.title AS title",
        "uni.search",
        &["query_text"],
    )
    .await;
    // Null: the vector alone decides.
    let r = run(
        &db,
        "CALL uni.search('Doc', {vector: 'embedding'}, null, $qvec, 2) \
         YIELD node RETURN node.title AS title",
    )
    .await?;
    assert_eq!(titles(&r)[0], "dense");
    // A text the fts arm reads is honoured beside the vector.
    let r = run(&db, &two_way("{}")).await?;
    assert_eq!(r.len(), 2);
    // A text that is needed may not be null.
    assert_refused(
        &db,
        "CALL uni.search('Doc', {fts: 'content'}, null, null, 2) YIELD node RETURN node",
        "uni.search",
        &["query_text"],
    )
    .await;
    Ok(())
}

/// Under `reranker: 'maxsim'` the reranked property is a multi-vector one; the
/// fts arm's text property is not a usable default, so it must be named.
#[tokio::test]
async fn search_maxsim_reranker_property_required() -> anyhow::Result<()> {
    let db = setup().await?;
    assert_refused(
        &db,
        &two_way("{reranker: 'maxsim', maxsim_query: [[1.0, 0.0]]}"),
        "uni.search",
        &["reranker_property", "multi-vector"],
    )
    .await;
    assert_refused(
        &db,
        "CALL uni.fts.query('Doc', 'content', 'zebra', 2, null, null, \
         {reranker: 'maxsim', maxsim_query: [[1.0, 0.0]]}) YIELD node RETURN node",
        "uni.fts.query",
        &["reranker_property"],
    )
    .await;
    // Named, it is honoured: MaxSim over `tokens2` with `{e1}` puts `dense` first.
    let r = run(
        &db,
        &two_way("{reranker: 'maxsim', reranker_property: 'tokens2', maxsim_query: [[0.0, 1.0]]}"),
    )
    .await?;
    assert_eq!(titles(&r)[0], "dense");
    Ok(())
}
