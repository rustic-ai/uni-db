// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A multi-vector search refines its candidates without being told to.
//!
//! Only the single-vector search applied an index's default `refine_factor`.
//! A multi-vector search ranked documents by quantized codes alone, and so did
//! the first stage of a MUVERA index, which left many of the best documents
//! out of the exact re-rank.
//!
//! The default must answer as its explicit value does, and find more of the
//! true best ten than `refine_factor: 1`, on documents of random directions,
//! where quantization loses most.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(multivector_default_refine)'

// Rust guideline compliant

use std::collections::HashSet;

use anyhow::Result;
use uni_common::Properties;
use uni_db::{DataType, Uni, Value};

const DIM: usize = 64;
const DOCS: usize = 1_500;
const TOKENS: usize = 4;
const QUERIES: usize = 10;
const K: usize = 10;

type Tokens = Vec<Vec<f32>>;

/// Deterministic xorshift generator.
struct Rng(u64);

impl Rng {
    fn unit(&mut self) -> Vec<f32> {
        let mut v: Vec<f32> = (0..DIM)
            .map(|_| {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                (self.0 >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            })
            .collect();
        let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
        for x in &mut v {
            *x /= norm;
        }
        v
    }

    fn document(&mut self) -> Tokens {
        (0..TOKENS).map(|_| self.unit()).collect()
    }
}

fn value(tokens: &[Vec<f32>]) -> Value {
    Value::List(tokens.iter().cloned().map(Value::Vector).collect())
}

/// The ten best documents by exact MaxSim; every vector has length 1.
fn best(corpus: &[Tokens], query: &[Vec<f32>]) -> HashSet<i64> {
    let score = |doc: &Tokens| -> f32 {
        query
            .iter()
            .map(|q| {
                doc.iter()
                    .map(|d| q.iter().zip(d).map(|(x, y)| x * y).sum::<f32>())
                    .fold(f32::NEG_INFINITY, f32::max)
            })
            .sum()
    };
    let mut ranked: Vec<(f32, i64)> = corpus.iter().map(score).zip(0..).collect();
    ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
    ranked.into_iter().take(K).map(|(_, id)| id).collect()
}

/// The answers to every query with the given search options.
async fn answers(db: &Uni, queries: &[Tokens], options: &str) -> Result<Vec<Vec<i64>>> {
    let session = db.session();
    let mut answers = Vec::new();
    for query in queries {
        let rows = session
            .query_with(&format!(
                "CALL uni.vector.query('Doc', 'tokens', $q, {K}, null, null, {{{options}}}) \
                 YIELD node, score RETURN node.id AS id ORDER BY score DESC, id"
            ))
            .param("q", value(query))
            .fetch_all()
            .await?;
        let ids: Result<Vec<i64>> = rows.iter().map(|row| Ok(row.get("id")?)).collect();
        answers.push(ids?);
    }
    Ok(answers)
}

/// Compares the default with `expected`, the factor it should be, and with 1.
async fn check(index: &str, expected: u32) -> Result<()> {
    let mut rng = Rng(0x5EED_CAFE);
    let corpus: Vec<Tokens> = (0..DOCS).map(|_| rng.document()).collect();
    let queries: Vec<Tokens> = (0..QUERIES).map(|_| rng.document()).collect();

    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("id", DataType::Int)
        .property(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: DIM })),
        )
        .apply()
        .await?;
    let rows: Vec<Properties> = corpus
        .iter()
        .zip(0..)
        .map(|(tokens, id)| {
            [
                ("id".to_string(), Value::Int(id)),
                ("tokens".to_string(), value(tokens)),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("Doc", rows).await?;
    tx.commit().await?;
    db.flush().await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "CREATE VECTOR INDEX doc_tokens FOR (d:Doc) ON (d.tokens) OPTIONS {{{index}}}"
    ))
    .await?;
    tx.commit().await?;

    let default = answers(&db, &queries, "nprobes: 4").await?;
    let named = format!("nprobes: 4, refine_factor: {expected}");
    assert_eq!(
        default,
        answers(&db, &queries, &named).await?,
        "the default is refine_factor {expected}"
    );

    let found = |answers: &[Vec<i64>]| -> usize {
        answers
            .iter()
            .zip(&queries)
            .map(|(ids, query)| {
                let best = best(&corpus, query);
                ids.iter().filter(|id| best.contains(id)).count()
            })
            .sum()
    };
    let unrefined = answers(&db, &queries, "nprobes: 4, refine_factor: 1").await?;
    let (with, without) = (found(&default), found(&unrefined));
    assert!(
        with > without,
        "of {} best documents, {with} found by default and {without} with refine_factor 1",
        QUERIES * K
    );
    Ok(())
}

/// 64 numbers in 4 bytes are compressed 64 times; a quarter of that is 16.
#[tokio::test]
async fn multivector_default_refine_over_product_quantization() -> Result<()> {
    check(
        "type: 'ivf_pq', partitions: 4, sub_vectors: 4, metric: 'cosine'",
        16,
    )
    .await
}

/// The encodings have 8 * 16 * 8 numbers, in 8 bytes: the factor is the
/// greatest, 32, cut to 25 for the 40 candidates that `k` = 10 asks for.
#[tokio::test]
async fn multivector_default_refine_over_muvera() -> Result<()> {
    check(
        "type: 'muvera', k_sim: 4, reps: 8, d_proj: 8, inner: 'ivf_pq', partitions: 4, \
         sub_vectors: 8",
        25,
    )
    .await
}
