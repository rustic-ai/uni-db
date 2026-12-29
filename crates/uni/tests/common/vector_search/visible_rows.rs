// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A search finds the best rows that are visible, however many better-ranked
//! rows were edited, deleted or relabeled away.
//!
//! A search index still matches the rows a change left behind, and the rows an
//! unflushed change hides. They were dropped after the answer had been cut to
//! `k`, or to `8 * k`: with 300 edited rows ranked above 20 matching ones, a
//! full-text search returned nothing.
//!
//! Every search kind is compared with a brute-force ranking of the visible
//! rows. The corpus has `n` near rows, which rank first in every kind until
//! they are changed; 20 far rows, which are then the best; and filler rows,
//! which no word or term of the queries matches. The approximate index is
//! probed whole and refined over every row, so that its answer is exact.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(visible_rows)'

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::Result;
use uni_common::Properties;
use uni_db::{DataType, IndexType, Session, Uni, UniConfig, Value};

const DIM: usize = 8;
const TERMS: usize = 100;
/// Far rows: those that match and stay.
const FAR: i64 = 20;
/// Filler rows; with the far ones enough to train product quantization.
const FILLER: i64 = 300;
/// Words in every text, so that the word count alone ranks matching texts.
const WORDS: usize = 40;
/// Where the filler rows' keys start.
const FILLER_KEY: i64 = 10_000;

/// One row, as the oracle knows it.
#[derive(Clone)]
struct Row {
    group: i64,
    /// How often the text says `apple`; the other words are `plum`.
    apples: usize,
    vector: Vec<f32>,
    tokens: Vec<Vec<f32>>,
    /// (term, weight)
    sparse: Vec<(u32, f32)>,
}

impl Row {
    /// A row `rank` places from the best, with `apples` and a `weight` of the
    /// queried term, neither of which a filler row has.
    fn new(rank: i64, apples: usize, weight: f32) -> Self {
        let off = 0.02 + 0.01 * rank as f32;
        // A direction of its own, and a distance that grows with the rank.
        let mut vector: Vec<f32> = (0..DIM)
            .map(|i| (rank as f32 * 0.7 + i as f32 * 1.9).sin())
            .collect();
        let norm = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
        for x in &mut vector {
            *x *= (1.0 + off) / norm;
        }
        let token = |axis: usize| {
            let mut v = vec![0.0; DIM];
            v[axis] = 1.0;
            v[DIM - 1] = off;
            v
        };
        Self {
            group: 1,
            apples,
            vector,
            tokens: vec![token(0), token(1)],
            sparse: if weight > 0.0 {
                vec![(1, weight)]
            } else {
                vec![(7, 1.0)]
            },
        }
    }

    /// What an edit leaves of a near row: worse than any filler row.
    fn gone() -> Self {
        Self::new(5_000, 0, 0.0)
    }

    fn text(&self) -> String {
        let words = |word: &str, n: usize| vec![word.to_string(); n];
        let mut all = words("apple", self.apples);
        all.extend(words("plum", WORDS - self.apples));
        all.join(" ")
    }

    fn properties(&self) -> Properties {
        let sparse = Value::SparseVector {
            indices: self.sparse.iter().map(|(t, _)| *t).collect(),
            values: self.sparse.iter().map(|(_, w)| *w).collect(),
        };
        [
            ("grp", Value::Int(self.group)),
            ("t", Value::String(self.text())),
            ("v", Value::Vector(self.vector.clone())),
            ("q", Value::Vector(self.vector.clone())),
            ("m", tokens_value(&self.tokens)),
            ("s", sparse),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect()
    }
}

fn tokens_value(tokens: &[Vec<f32>]) -> Value {
    Value::List(tokens.iter().cloned().map(Value::Vector).collect())
}

fn axis(i: usize) -> Vec<f32> {
    let mut v = vec![0.0; DIM];
    v[i] = 1.0;
    v
}

/// The visible rows of label `D`, by key.
type Model = BTreeMap<i64, Row>;

/// Near rows have the keys `1..=n`, far rows `-1..=-FAR`, best first.
fn corpus(n: i64) -> Model {
    let near = (1..=n).map(|i| (i, Row::new(i, 30, 90.0)));
    let far = (1..=FAR).map(|i| {
        let row = Row::new(n + i, (FAR + 1 - i) as usize, (2 * (FAR + 1 - i)) as f32);
        (-i, row)
    });
    let filler = (0..FILLER).map(|i| (FILLER_KEY + i, Row::new(1_000 + i, 0, 0.0)));
    near.chain(far).chain(filler).collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Text,
    Flat,
    Approximate,
    MultiVector,
    Sparse,
    Hybrid,
}

const KINDS: [Kind; 6] = [
    Kind::Text,
    Kind::Flat,
    Kind::Approximate,
    Kind::MultiVector,
    Kind::Sparse,
    Kind::Hybrid,
];

/// The keys of the best `k` rows by `score`, higher first.
fn best(model: &Model, k: usize, score: impl Fn(&Row) -> Option<f64>) -> Vec<i64> {
    let mut all: Vec<(i64, f64)> = model
        .iter()
        .filter_map(|(key, row)| Some((*key, score(row)?)))
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.into_iter().take(k).map(|(key, _)| key).collect()
}

fn text_score(row: &Row) -> Option<f64> {
    // Texts are equally long, so BM25 ranks them by how often the word occurs.
    (row.apples > 0).then_some(row.apples as f64)
}

/// The queried vector is the origin.
fn vector_score(row: &Row) -> Option<f64> {
    Some(
        -row.vector
            .iter()
            .map(|x| f64::from(*x).powi(2))
            .sum::<f64>(),
    )
}

fn sparse_score(row: &Row) -> Option<f64> {
    let hit = row.sparse.iter().find(|(term, _)| *term == 1)?;
    Some(f64::from(hit.1))
}

fn maxsim(row: &Row) -> Option<f64> {
    let cosine = |q: &[f32], d: &[f32]| {
        let dot = |a: &[f32], b: &[f32]| -> f64 {
            a.iter()
                .zip(b)
                .map(|(x, y)| f64::from(*x) * f64::from(*y))
                .sum()
        };
        dot(q, d) / (dot(q, q) * dot(d, d)).sqrt()
    };
    Some(
        [axis(0), axis(1)]
            .iter()
            .map(|q| {
                row.tokens
                    .iter()
                    .map(|d| cosine(q, d))
                    .fold(f64::NEG_INFINITY, f64::max)
            })
            .sum(),
    )
}

/// The brute-force answer.
fn expected(model: &Model, kind: Kind, k: usize) -> Vec<i64> {
    match kind {
        Kind::Text => best(model, k, text_score),
        Kind::Flat | Kind::Approximate => best(model, k, vector_score),
        Kind::MultiVector => best(model, k, maxsim),
        Kind::Sparse => best(model, k, sparse_score),
        Kind::Hybrid => {
            // Reciprocal rank fusion of the three arms, each `2 * k` deep.
            let mut fused: HashMap<i64, f64> = HashMap::new();
            for arm in [
                best(model, 2 * k, vector_score),
                best(model, 2 * k, text_score),
                best(model, 2 * k, sparse_score),
            ] {
                for (rank, key) in arm.into_iter().enumerate() {
                    *fused.entry(key).or_default() += 1.0 / (61.0 + rank as f64);
                }
            }
            let mut fused: Vec<_> = fused.into_iter().collect();
            fused.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            fused.into_iter().take(k).map(|(key, _)| key).collect()
        }
    }
}

/// The engine's answer, best first.
async fn found(session: &Session, kind: Kind, k: usize, filter: &str) -> Result<Vec<i64>> {
    let call = match kind {
        Kind::Text => format!("uni.fts.query('D', 't', 'apple', {k}, {filter})"),
        Kind::Flat => format!("uni.vector.query('D', 'v', $origin, {k}, {filter})"),
        Kind::Approximate => format!(
            "uni.vector.query('D', 'q', $origin, {k}, {filter}, null, \
             {{nprobes: 2, refine_factor: 1000}})"
        ),
        Kind::MultiVector => format!("uni.vector.query('D', 'm', $tokens, {k}, {filter})"),
        Kind::Sparse => format!("uni.sparse.query('D', 's', $sparse, {k}, {filter})"),
        Kind::Hybrid => format!(
            "uni.search('D', {{vector: 'v', fts: 't', sparse: 's'}}, 'apple', $origin, {k}, \
             {filter}, {{sparse_query: $sparse, over_fetch: 2.0}})"
        ),
    };
    let query = format!("CALL {call} YIELD node, score RETURN node.k AS k ORDER BY score DESC");
    let mut run = session.query_with(&query);
    if call.contains("$origin") {
        run = run.param("origin", Value::Vector(vec![0.0; DIM]));
    }
    if call.contains("$tokens") {
        run = run.param("tokens", tokens_value(&[axis(0), axis(1)]));
    }
    if call.contains("$sparse") {
        let sparse = Value::SparseVector {
            indices: vec![1],
            values: vec![1.0],
        };
        run = run.param("sparse", sparse);
    }
    let rows = run.fetch_all().await?;
    rows.iter().map(|row| Ok(row.get::<i64>("k")?)).collect()
}

/// Compares every kind of search with the oracle, for `k` of 1, 10 and 20.
async fn check(session: &Session, model: &Model, filter: &str, at: &str) -> Result<()> {
    let mut wrong = Vec::new();
    for kind in KINDS {
        for k in [1, 10, 20] {
            let want = expected(model, kind, k);
            assert_eq!(want.len(), k, "the oracle has {k} rows for {kind:?}");
            let got = found(session, kind, k, filter).await?;
            if got != want {
                wrong.push(format!("{kind:?}, k = {k}: {got:?}, expected {want:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{at}:\n{}", wrong.join("\n"));
    Ok(())
}

/// An empty database that keeps every row version it writes.
async fn empty() -> Result<Uni> {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    // Compaction removes the superseded rows this is about. Without it, the
    // write throttle would stop writes after a few dozen flushes.
    config.compaction.enabled = false;
    config.throttle.soft_limit = 1_000;
    config.throttle.hard_limit = 2_000;
    Ok(Uni::in_memory().config(config).build().await?)
}

/// Inserts `rows` of `label` and flushes them.
async fn load(db: &Uni, label: &str, rows: Vec<Properties>) -> Result<()> {
    let session = db.session();
    let tx = session.tx().await?;
    tx.bulk_insert_vertices(label, rows).await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(())
}

async fn open(model: &Model) -> Result<Uni> {
    let db = empty().await?;
    let vector = || DataType::Vector { dimensions: DIM };
    db.schema()
        .label("D")
        .property("k", DataType::Int)
        .property("grp", DataType::Int)
        .property_nullable("t", DataType::String)
        .property_nullable("v", vector())
        .property_nullable("q", vector())
        .property_nullable("m", DataType::List(Box::new(vector())))
        .property_nullable("s", DataType::SparseVector { dimensions: TERMS })
        .index("s", IndexType::sparse(TERMS))
        .apply()
        .await?;
    let rows = model
        .iter()
        .map(|(key, row)| {
            let mut properties = row.properties();
            properties.insert("k".to_string(), Value::Int(*key));
            properties
        })
        .collect();
    load(&db, "D", rows).await?;
    let session = db.session();
    for index in [
        "CREATE FULLTEXT INDEX d_t FOR (n:D) ON EACH [n.t]",
        "CREATE VECTOR INDEX d_v FOR (n:D) ON (n.v) OPTIONS {type: 'flat', metric: 'l2'}",
        "CREATE VECTOR INDEX d_q FOR (n:D) ON (n.q) \
         OPTIONS {type: 'ivf_pq', partitions: 2, sub_vectors: 4, metric: 'l2'}",
        "CREATE VECTOR INDEX d_m FOR (n:D) ON (n.m) OPTIONS {type: 'flat', metric: 'cosine'}",
    ] {
        execute(&session, index, &[]).await?;
    }
    let indexes = db.indexes().list(Some("D"));
    for name in ["d_t", "d_v", "d_q", "d_m"] {
        let built = indexes
            .iter()
            .any(|i| i.name() == name && i.metadata().last_built_at.is_some());
        assert!(built, "index {name} is not built");
    }
    Ok(db)
}

async fn execute(session: &Session, statement: &str, params: &[(&str, Value)]) -> Result<()> {
    let tx = session.tx().await?;
    let mut run = tx.execute_with(statement);
    for (name, value) in params {
        run = run.param(*name, value.clone());
    }
    run.run().await?;
    tx.commit().await?;
    Ok(())
}

/// How the near rows leave the answer.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// New values, which match nothing or rank last.
    Edit,
    Delete,
    Relabel,
    /// The searches filter on `grp`, and the rows change that alone.
    Filter,
}

impl Change {
    fn filter(self) -> &'static str {
        match self {
            Self::Filter => "'grp = 1'",
            _ => "null",
        }
    }

    /// Changes the near rows with the keys `from..=to`, in `model` too.
    async fn apply(self, session: &Session, model: &mut Model, from: i64, to: i64) -> Result<()> {
        if from > to {
            return Ok(());
        }
        let gone = Row::gone();
        let (statement, params): (&str, Vec<(String, Value)>) = match self {
            Self::Edit => (
                "SET n.t = $t, n.v = $v, n.q = $q, n.m = $m, n.s = $s",
                gone.properties()
                    .into_iter()
                    .filter(|(name, _)| name != "grp")
                    .collect(),
            ),
            Self::Delete => ("DETACH DELETE n", Vec::new()),
            Self::Relabel => ("REMOVE n:D", Vec::new()),
            Self::Filter => ("SET n.grp = 2", Vec::new()),
        };
        let params: Vec<(&str, Value)> = params
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        execute(
            session,
            &format!("MATCH (n:D) WHERE n.k >= {from} AND n.k <= {to} {statement}"),
            &params,
        )
        .await?;
        for key in from..=to {
            match self {
                Self::Edit => {
                    model.insert(key, gone.clone());
                }
                // A row outside the filter is as absent as a deleted one.
                Self::Delete | Self::Relabel | Self::Filter => {
                    model.remove(&key);
                }
            }
        }
        Ok(())
    }
}

/// Changes the `n` near rows, half of them flushed first when `mixed`, and
/// checks before and after the last flush.
async fn case(session: &Session, change: Change, n: i64, mixed: bool, at: &str) -> Result<()> {
    let mut model = corpus(n);
    let filter = change.filter();
    let half = if mixed { n / 2 } else { 0 };
    if mixed {
        change.apply(session, &mut model, 1, half).await?;
        session.flush().await?;
    }
    change.apply(session, &mut model, half + 1, n).await?;
    let at = format!("{at}, {change:?} of {n}, mixed: {mixed}");
    check(session, &model, filter, &format!("{at}, unflushed")).await?;
    session.flush().await?;
    check(session, &model, filter, &format!("{at}, flushed")).await
}

const SIZES: [(i64, bool); 5] = [
    (0, false),
    (5, false),
    (100, false),
    (100, true),
    (300, false),
];

async fn on_primary(change: Change) -> Result<()> {
    for (n, mixed) in SIZES {
        let db = open(&corpus(n)).await?;
        case(&db.session(), change, n, mixed, "primary").await?;
    }
    Ok(())
}

async fn on_fork(change: Change) -> Result<()> {
    for (n, mixed) in SIZES {
        let model = corpus(n);
        let db = open(&model).await?;
        let fork = db.session().fork("changed").await?;
        case(&fork, change, n, mixed, "fork").await?;
        // Primary still has the near rows; the fork's changes hide nothing here.
        let near = found(&db.session(), Kind::Flat, 1, "null").await?;
        assert_eq!(near, expected(&model, Kind::Flat, 1), "primary, {n} near");
    }
    Ok(())
}

#[tokio::test]
async fn visible_rows_after_edits() -> Result<()> {
    on_primary(Change::Edit).await
}

#[tokio::test]
async fn visible_rows_after_deletes() -> Result<()> {
    on_primary(Change::Delete).await
}

#[tokio::test]
async fn visible_rows_after_relabels() -> Result<()> {
    on_primary(Change::Relabel).await
}

#[tokio::test]
async fn visible_rows_after_leaving_the_filter() -> Result<()> {
    on_primary(Change::Filter).await
}

#[tokio::test]
async fn visible_rows_after_edits_on_a_fork() -> Result<()> {
    on_fork(Change::Edit).await
}

#[tokio::test]
async fn visible_rows_after_deletes_on_a_fork() -> Result<()> {
    on_fork(Change::Delete).await
}

#[tokio::test]
async fn visible_rows_after_relabels_on_a_fork() -> Result<()> {
    on_fork(Change::Relabel).await
}

#[tokio::test]
async fn visible_rows_after_leaving_the_filter_on_a_fork() -> Result<()> {
    on_fork(Change::Filter).await
}

/// One row with 41 stored versions, 40 of which match better than any other.
#[tokio::test]
async fn visible_rows_beside_many_versions_of_one_row() -> Result<()> {
    let mut model = corpus(1);
    let db = open(&model).await?;
    let session = db.session();
    for version in 2..=41 {
        let mut row = if version == 41 {
            Row::gone()
        } else {
            Row::new(1, 30, 90.0)
        };
        row.group = version;
        let params: Vec<(String, Value)> = row.properties().into_iter().collect();
        let params: Vec<(&str, Value)> = params
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        execute(
            &session,
            "MATCH (n:D {k: 1}) SET n.grp = $grp, n.t = $t, n.v = $v, n.q = $q, n.m = $m, \
             n.s = $s",
            &params,
        )
        .await?;
        db.flush().await?;
        model.insert(1, row);
    }
    check(&session, &model, "null", "41 versions").await
}

/// A page of a multi-vector index holds the best single vectors, so a few
/// documents with many alike vectors fill it. The search then has fewer
/// documents than it asked for, but not all there are.
#[tokio::test]
async fn visible_rows_of_documents_with_many_vectors() -> Result<()> {
    const DOCS: i64 = 100;
    const VECTORS: usize = 60;
    let db = empty().await?;
    db.schema()
        .label("Long")
        .property("k", DataType::Int)
        .property(
            "m",
            DataType::List(Box::new(DataType::Vector { dimensions: DIM })),
        )
        .apply()
        .await?;
    let rows = (0..DOCS)
        .map(|key| {
            let tokens: Vec<Vec<f32>> = (0..VECTORS)
                .map(|i| {
                    let mut v = axis(0);
                    v[DIM - 1] = 0.02 + 0.01 * key as f32 + 1e-5 * i as f32;
                    v
                })
                .collect();
            [
                ("k".to_string(), Value::Int(key)),
                ("m".to_string(), tokens_value(&tokens)),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    load(&db, "Long", rows).await?;
    let session = db.session();
    execute(
        &session,
        "CREATE VECTOR INDEX long_m FOR (n:Long) ON (n.m) OPTIONS {type: 'flat', metric: 'cosine'}",
        &[],
    )
    .await?;
    let ten_best = async || -> Result<Vec<i64>> {
        let rows = session
            .query_with(
                "CALL uni.vector.query('Long', 'm', $q, 10) YIELD node, score \
                 RETURN node.k AS k ORDER BY score DESC",
            )
            .param("q", tokens_value(&[axis(0)]))
            .fetch_all()
            .await?;
        rows.iter().map(|row| Ok(row.get::<i64>("k")?)).collect()
    };
    assert_eq!(ten_best().await?, (0..10).collect::<Vec<_>>(), "unchanged");
    execute(
        &session,
        "MATCH (n:Long) WHERE n.k < 30 DETACH DELETE n",
        &[],
    )
    .await?;
    let left: Vec<i64> = (30..40).collect();
    assert_eq!(ten_best().await?, left, "deleted, unflushed");
    db.flush().await?;
    assert_eq!(ten_best().await?, left, "deleted, flushed");
    Ok(())
}

/// More unflushed changes than the re-rank takes flushed candidates (1000):
/// the changed documents must not use up those places.
#[tokio::test]
async fn visible_rows_beside_a_thousand_changed_documents() -> Result<()> {
    const NEAR: i64 = 1_100;
    let db = empty().await?;
    db.schema()
        .label("M")
        .property("k", DataType::Int)
        .property(
            "m",
            DataType::List(Box::new(DataType::Vector { dimensions: DIM })),
        )
        .apply()
        .await?;
    let rows = (1..=NEAR + FAR)
        .map(|key| {
            [
                ("k".to_string(), Value::Int(key)),
                ("m".to_string(), tokens_value(&Row::new(key, 0, 0.0).tokens)),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    load(&db, "M", rows).await?;
    let session = db.session();
    execute(
        &session,
        "MATCH (n:M) WHERE n.k <= $near SET n.m = $gone",
        &[
            ("near", Value::Int(NEAR)),
            ("gone", tokens_value(&Row::gone().tokens)),
        ],
    )
    .await?;
    let want: Vec<i64> = (NEAR + 1..=NEAR + 10).collect();
    for state in ["unflushed", "flushed"] {
        let rows = session
            .query_with(
                "CALL uni.vector.query('M', 'm', $q, 10) YIELD node, score \
                 RETURN node.k AS k ORDER BY score DESC",
            )
            .param("q", tokens_value(&[axis(0), axis(1)]))
            .fetch_all()
            .await?;
        let got: Vec<i64> = rows
            .iter()
            .map(|row| row.get::<i64>("k"))
            .collect::<std::result::Result<_, _>>()?;
        assert_eq!(got, want, "{state}");
        db.flush().await?;
    }
    Ok(())
}

/// A search for more than a thousand rows finds that many, of every kind.
#[tokio::test]
async fn visible_rows_beyond_a_thousand() -> Result<()> {
    const ROWS: i64 = 1_500;
    let model: Model = (1..=ROWS)
        .map(|key| (key, Row::new(key, 30, 90.0)))
        .collect();
    let db = open(&model).await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for kind in KINDS {
        for k in [1_000, 1_001, 1_200, ROWS as usize] {
            let got = found(&session, kind, k, "null").await?;
            let right = match kind {
                Kind::Flat | Kind::Approximate | Kind::MultiVector => {
                    got == expected(&model, kind, k)
                }
                // Every text and every weight is as good as the others, so
                // that any `k` different rows are the best ones.
                Kind::Text | Kind::Sparse | Kind::Hybrid => {
                    let keys: BTreeSet<i64> = got.iter().copied().collect();
                    got.len() == k && keys.len() == k
                }
            };
            if !right {
                wrong.push(format!("{kind:?}, k = {k}: {} rows", got.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The keys a full-text search for `apple` finds, in key order.
async fn apples(db: &Uni, label: &str, property: &str, k: usize) -> Result<Vec<i64>> {
    let rows = db
        .session()
        .query(&format!(
            "CALL uni.fts.query('{label}', '{property}', 'apple', {k}) YIELD node \
             RETURN node.k AS k ORDER BY k"
        ))
        .await?;
    rows.iter().map(|row| Ok(row.get::<i64>("k")?)).collect()
}

/// The rows a full-text index covers and those written after it are searched
/// apart, and each part is cut to `k`. Old versions that fill the first part
/// must not leave the answer to weaker rows of the second.
#[tokio::test]
async fn visible_rows_that_the_index_covers_beside_newer_ones() -> Result<()> {
    let row = |key: i64, apples: usize| -> Properties {
        [
            ("k".to_string(), Value::Int(key)),
            (
                "t".to_string(),
                Value::String(Row::new(0, apples, 0.0).text()),
            ),
        ]
        .into_iter()
        .collect()
    };
    let db = empty().await?;
    db.schema()
        .label("P")
        .property("k", DataType::Int)
        .property("t", DataType::String)
        .apply()
        .await?;
    // Covered: 1 to 100 rank first, then 101 to 110.
    let covered = (1..=100).map(|key| row(key, 30));
    let covered = covered.chain((101..=110).map(|key| row(key, 20)));
    load(
        &db,
        "P",
        covered
            .chain((1_000..1_300).map(|key| row(key, 0)))
            .collect(),
    )
    .await?;
    let session = db.session();
    let index = "CREATE FULLTEXT INDEX p_t FOR (n:P) ON EACH [n.t]";
    execute(&session, index, &[]).await?;
    // Not covered, and far weaker.
    load(&db, "P", (201..=210).map(|key| row(key, 1)).collect()).await?;
    execute(
        &session,
        "MATCH (n:P) WHERE n.k <= 100 SET n.t = 'plum'",
        &[],
    )
    .await?;
    let best: Vec<i64> = (101..=110).collect();
    let all: Vec<i64> = (101..=110).chain(201..=210).collect();
    for state in ["unflushed", "flushed"] {
        assert_eq!(apples(&db, "P", "t", 10).await?, best, "{state}, k = 10");
        assert_eq!(apples(&db, "P", "t", 20).await?, all, "{state}, k = 20");
        db.flush().await?;
    }
    Ok(())
}

/// A JSON full-text index searches a column derived from the property, and the
/// unflushed rows name the property.
#[tokio::test]
async fn visible_rows_of_a_json_full_text_index() -> Result<()> {
    let db = empty().await?;
    let session = db.session();
    execute(&session, "CREATE LABEL J (k INT, doc JSON)", &[]).await?;
    for (from, to, text) in [(1, 100, "apple apple apple"), (101, 110, "apple plum plum")] {
        execute(
            &session,
            &format!(
                "UNWIND range({from}, {to}) AS k CREATE (:J {{k: k, doc: {{title: '{text}'}}}})"
            ),
            &[],
        )
        .await?;
    }
    db.flush().await?;
    let index = "CREATE JSON FULLTEXT INDEX j_doc FOR (n:J) ON doc";
    execute(&session, index, &[]).await?;
    assert_eq!(apples(&db, "J", "doc", 200).await?.len(), 110, "unchanged");
    execute(
        &session,
        "MATCH (n:J) WHERE n.k <= 100 SET n.doc = {title: 'plum'}",
        &[],
    )
    .await?;
    let left: Vec<i64> = (101..=110).collect();
    for state in ["unflushed", "flushed"] {
        assert_eq!(apples(&db, "J", "doc", 10).await?, left, "{state}");
        db.flush().await?;
    }
    Ok(())
}
