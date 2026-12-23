// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `similar_to()` expression function — unified similarity scoring.
//!
//! Dispatches to vector cosine similarity, BM25 full-text scoring, or
//! hybrid fusion based on schema types. Returns a float in `[0, 1]`
//! where higher means more similar.
//!
//! This is a **point computation** (score one bound node), not a search
//! (top-K index scan). It works in WHERE, RETURN, WITH, ORDER BY, and
//! Locy rule bodies.

use anyhow::Result;
use arrow_array::types::Float32Type;
use arrow_array::{Array, FixedSizeListArray, cast::AsArray};
use arrow_schema::DataType;
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use std::borrow::Borrow;
use uni_common::Value;
use uni_common::core::schema::{DistanceMetric, Schema};
use uni_common::options::{OptionError, OptionErrorKind, OptionMap};

use crate::fusion;

/// Named error types for `similar_to()` validation failures.
#[derive(Debug, thiserror::Error)]
pub enum SimilarToError {
    #[error("similar_to: property '{label}.{property}' has no vector or full-text index")]
    NoIndex { label: String, property: String },

    #[error(
        "similar_to: source {source_index} is FTS-indexed but query is a vector (FTS cannot score against vectors)"
    )]
    TypeMismatch { source_index: usize },

    #[error(
        "similar_to: source {source_index} is a vector property but query is a string, and the index has no embedding config for auto-embedding"
    )]
    NoEmbeddingConfig { source_index: usize },

    /// A refused option: unknown, outside the chosen method, mistyped, or
    /// inconsistent with the sources (weights per source, `fts_k` without a
    /// full-text source). The option error is this error's source, so the
    /// API reports it as `UniError::InvalidArgument { arg: "similar_to" }`.
    /// (Not `transparent`: that would hide the option error from the source
    /// chain the API reads.)
    #[error("{0}")]
    Option(#[from] OptionError),

    #[error("similar_to: {message}")]
    InvalidOption { message: String },

    #[error("similar_to: vector dimensions mismatch: {a} vs {b}")]
    DimensionMismatch { a: usize, b: usize },

    #[error("similar_to: expected vector or list of numbers, got {actual}")]
    InvalidVectorValue { actual: String },

    #[error("similar_to takes 2 or 3 arguments (sources, queries [, options]), got {count}")]
    InvalidArity { count: usize },

    #[error("similar_to requires GraphExecutionContext")]
    NoGraphContext,
}

/// The name of `similar_to`'s option map in errors (`InvalidArgument { arg }`).
pub const OPTIONS_CONTEXT: &str = "similar_to";

/// Fusion method for multi-source scoring.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum FusionMethod {
    /// Equal-weight mean of the per-source scores (default).
    #[default]
    Mean,
    /// Weighted sum of per-source scores.
    Weighted,
    /// Reciprocal Rank Fusion. It needs ranked lists, which a per-row score
    /// does not have, so it is accepted only with a single source (where
    /// nothing is fused); [`validate_options`] refuses it otherwise.
    Rrf,
}

/// Options for `similar_to()` controlling fusion and scoring behavior.
#[derive(Debug, Clone, Default)]
pub struct SimilarToOptions {
    /// Fusion algorithm when multiple sources are present.
    pub method: FusionMethod,
    /// Per-source weights; `Some` exactly when `method` is
    /// [`FusionMethod::Weighted`]. Must sum to 1.0.
    pub weights: Option<Vec<f32>>,
    /// BM25 saturation constant for FTS normalization; `None` when not
    /// given (see [`SimilarToOptions::fts_k`]).
    pub fts_k: Option<f32>,
}

impl SimilarToOptions {
    /// The BM25 saturation constant in effect (default 1.0).
    #[must_use]
    pub fn fts_k(&self) -> f32 {
        self.fts_k.unwrap_or(1.0)
    }
}

/// Parses `similar_to`'s options argument: a map or `null`.
///
/// `method` selects the keys that are read; every other key is refused.
/// `weights` is read (and required) only under `method: 'weighted'`.
///
/// # Errors
///
/// [`SimilarToError::Option`] for a non-map, an unknown key, a key outside
/// the chosen method (`weights` without `method: 'weighted'`, `k`), an
/// unknown method, or a mistyped or out-of-range value.
pub fn parse_options(value: &Value) -> Result<SimilarToOptions, SimilarToError> {
    let mut map = OptionMap::from_value(OPTIONS_CONTEXT, value)?
        .with_other_mode_key("weights", "method 'weighted'")
        .with_other_mode_key(
            "k",
            "rank fusion (CALL uni.search, option rrf_k); similar_to scores one row at a \
             time and has no rank constant",
        );
    let method = match map.take_enum("method", &["mean", "weighted", "rrf"])? {
        Some("weighted") => FusionMethod::Weighted,
        Some("rrf") => FusionMethod::Rrf,
        _ => FusionMethod::Mean,
    };
    let weights = match method {
        FusionMethod::Weighted => {
            map.set_mode("method 'weighted'");
            Some(map.require::<Vec<f32>>("weights")?)
        }
        FusionMethod::Mean => {
            map.set_mode("method 'mean'");
            None
        }
        FusionMethod::Rrf => {
            map.set_mode("method 'rrf'");
            None
        }
    };
    let fts_k = map.take_in::<f32, _>(
        "fts_k",
        (std::ops::Bound::Excluded(0.0), std::ops::Bound::Unbounded),
    )?;
    map.finish()?;
    Ok(SimilarToOptions {
        method,
        weights,
        fts_k,
    })
}

fn option_error(key: &str, kind: OptionErrorKind, detail: String) -> SimilarToError {
    SimilarToError::Option(OptionError::new(OPTIONS_CONTEXT, Some(key), kind, detail))
}

/// What type of source a property represents.
#[derive(Debug, Clone)]
pub enum SourceType {
    /// Vector property with a vector index.
    Vector {
        metric: DistanceMetric,
        has_embedding_config: bool,
    },
    /// String property with a full-text index.
    Fts,
}

/// Resolve the source type for a property given the schema.
pub fn resolve_source_type(
    schema: &Schema,
    label: &str,
    property: &str,
) -> Result<SourceType, SimilarToError> {
    // Check vector index first
    if let Some(vec_config) = schema.vector_index_for_property(label, property) {
        return Ok(SourceType::Vector {
            metric: vec_config.metric.clone(),
            has_embedding_config: vec_config.embedding_config.is_some(),
        });
    }

    // Check full-text index
    if schema
        .fulltext_index_for_property(label, property)
        .is_some()
    {
        return Ok(SourceType::Fts);
    }

    Err(SimilarToError::NoIndex {
        label: label.to_string(),
        property: property.to_string(),
    })
}

/// Compute cosine similarity between two vectors, returning a score in [-1, 1].
///
/// Arithmetic is performed in f64 (see `cosine_similarity_inner`) and the
/// clamped result is narrowed to f32.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> Result<f32, SimilarToError> {
    cosine_similarity_inner(a, b).map(|sim| sim as f32)
}

/// Score two vectors using the specified distance metric, returning a similarity
/// score where higher means more similar.
///
/// - **Cosine**: raw cosine similarity in \[-1, 1\] (delegates to [`cosine_similarity`]).
/// - **L2**: `1 / (1 + d²)` where d² is squared Euclidean distance; range (0, 1\].
/// - **Dot**: raw dot product (for normalised vectors equals cosine similarity).
pub fn score_vectors(a: &[f32], b: &[f32], metric: &DistanceMetric) -> Result<f32, SimilarToError> {
    if a.len() != b.len() {
        return Err(SimilarToError::DimensionMismatch {
            a: a.len(),
            b: b.len(),
        });
    }
    match metric {
        // The cosine does not go through `compute_distance`.
        DistanceMetric::Cosine => cosine_similarity(a, b),
        // compute_distance returns -dot (LanceDB convention: lower = more similar).
        // Negate to recover the actual dot product as a similarity score.
        DistanceMetric::Dot => Ok(-metric.compute_distance(a, b)),
        // L2 and all other metrics (#[non_exhaustive]): normalise via calculate_score.
        // `compute_distance` panics for the binary metrics (Hamming, Jaccard).
        _ => Ok(calculate_score(metric.compute_distance(a, b), metric)),
    }
}

/// The rows of a `FixedSizeList<Float32>` value, read as `&[f32]` slices of its
/// values buffer: the Arrow shape of a declared vector property.
///
/// A scalar answers every row with its one vector. Scoring a pair this way
/// converts and allocates nothing, where going through [`Value`] costs several
/// allocations per row.
pub struct F32Rows {
    list: FixedSizeListArray,
    values: arrow::buffer::ScalarBuffer<f32>,
    width: usize,
    scalar: bool,
}

impl F32Rows {
    /// `None` unless `value` is a `FixedSizeList<Float32>` array or scalar.
    pub fn try_new(value: &ColumnarValue) -> Option<Self> {
        let (list, scalar) = match value {
            ColumnarValue::Array(array) => (array.as_fixed_size_list_opt()?.clone(), false),
            ColumnarValue::Scalar(ScalarValue::FixedSizeList(list)) if list.len() == 1 => {
                (list.as_ref().clone(), true)
            }
            ColumnarValue::Scalar(_) => return None,
        };
        if list.values().data_type() != &DataType::Float32 {
            return None;
        }
        let values = list.values().as_primitive::<Float32Type>().values().clone();
        let width = usize::try_from(list.value_length()).ok()?;
        Some(Self {
            list,
            values,
            width,
            scalar,
        })
    }

    /// The number of components in every row.
    pub fn width(&self) -> usize {
        self.width
    }

    /// Whether this is an array, with one vector per row, and not a scalar.
    pub fn is_array(&self) -> bool {
        !self.scalar
    }

    /// The vector at `row`, or `None` where the row is NULL. A NULL row's
    /// components are stored as zeros, which would otherwise score as a zero
    /// vector.
    pub fn row(&self, row: usize) -> Option<&[f32]> {
        let row = if self.scalar { 0 } else { row };
        if self.list.is_null(row) {
            return None;
        }
        let start = usize::try_from(self.list.value_offset(row)).ok()?;
        Some(&self.values[start..start + self.width])
    }
}

/// Compute the MaxSim (late-interaction / ColBERT) score between a query and a
/// document, each represented as a set of token vectors.
///
/// MaxSim is `Σ_i max_j score_vectors(query_i, doc_j, metric)`: for every query
/// token take its best match across all document tokens, then sum. Per-token
/// scoring reuses [`score_vectors`], so the metric's normalisation matches the
/// rest of the engine. Default metric for late interaction is `Cosine`.
///
/// An empty query, or a query token with no document tokens to match against,
/// contributes `0` rather than erroring.
///
/// # Errors
/// Returns [`SimilarToError::DimensionMismatch`] if a query token and a document
/// token differ in length.
pub fn maxsim(
    query: &[Vec<f32>],
    doc: &[Vec<f32>],
    metric: &DistanceMetric,
) -> Result<f32, SimilarToError> {
    let mut total = 0.0_f32;
    for q in query {
        let mut best: Option<f32> = None;
        for d in doc {
            let sim = score_vectors(q, d, metric)?;
            best = Some(best.map_or(sim, |b| b.max(sim)));
        }
        // `None` means the document had no tokens: that query token scores 0.
        total += best.unwrap_or(0.0);
    }
    Ok(total)
}

/// Convert a raw distance value into a normalised similarity score.
///
/// The conversion depends on the distance metric:
/// - **Cosine**: `(2 - d) / 2` (LanceDB cosine distance ranges 0..2)
/// - **Dot**: `-d` — [`DistanceMetric::compute_distance`] returns `-dot`, so
///   negating recovers the dot product as the similarity measure
/// - **L2** and others: `1 / (1 + d)`
pub fn calculate_score(distance: f32, metric: &DistanceMetric) -> f32 {
    match metric {
        DistanceMetric::Cosine => (2.0 - distance) / 2.0,
        DistanceMetric::Dot => -distance,
        _ => 1.0 / (1.0 + distance),
    }
}

/// Normalize a BM25 score to [0, 1] using a saturation function.
///
/// `normalized = score / (score + fts_k)` where `fts_k` defaults to 1.0.
pub fn normalize_bm25(score: f32, fts_k: f32) -> f32 {
    if score <= 0.0 {
        return 0.0;
    }
    score / (score + fts_k)
}

/// Compute pure vector-vs-vector similarity (no storage access needed).
///
/// Both values must be `Value::List` of numbers or `Value::Vector`: the result
/// is their cosine similarity. Two multi-vectors (lists of token vectors) score
/// by MaxSim with a cosine per token, `v2` being the query and `v1` the
/// document — the same score the multi-vector index ranks by.
///
/// The cosine is computed and returned in f64 whatever the input width. f32
/// inputs (`Value::Vector`) are widened, never the result narrowed: rounding
/// an exact 0.8 to f32 gives 0.800000011920929, which passes `> 0.8`.
pub fn eval_similar_to_pure(v1: &Value, v2: &Value) -> Result<Value> {
    // NULL propagates: a NULL operand yields NULL, not an error. `values_to_array`
    // renders `Value::Null` as an Arrow null, matching 3VL semantics.
    if matches!(v1, Value::Null) || matches!(v2, Value::Null) {
        return Ok(Value::Null);
    }
    if let (Some(doc), Some(query)) = (as_multivector(v1), as_multivector(v2)) {
        let score = maxsim(&query?, &doc?, &DistanceMetric::Cosine)?;
        return Ok(Value::Float(f64::from(score)));
    }
    // Fast path: at least one input is a List — use f64 to avoid f32 precision loss.
    let has_list = matches!(v1, Value::List(_)) || matches!(v2, Value::List(_));
    let f64_vecs = has_list
        .then(|| value_to_f64_vec(v1).ok().zip(value_to_f64_vec(v2).ok()))
        .flatten();
    if let Some((vec1, vec2)) = f64_vecs {
        let sim = cosine_similarity_inner(&vec1, &vec2)?;
        return Ok(Value::Float(sim));
    }
    // Fallback: `Value::Vector` operands (stored f32 data), widened to f64.
    let vec1 = value_to_f32_vec(v1)?;
    let vec2 = value_to_f32_vec(v2)?;
    let sim = cosine_similarity_inner(&vec1, &vec2)?;
    Ok(Value::Float(sim))
}

/// Reads `v` as a multi-vector: a non-empty list whose items are all vectors.
///
/// `None` when `v` is not one (a flat vector, a scalar list, an empty list);
/// `Some(Err)` when an item is a list with a non-numeric element.
pub fn as_multivector(v: &Value) -> Option<Result<Vec<Vec<f32>>, SimilarToError>> {
    let Value::List(items) = v else {
        return None;
    };
    let is_token = |item: &Value| matches!(item, Value::Vector(_) | Value::List(_));
    if items.is_empty() || !items.iter().all(is_token) {
        return None;
    }
    Some(items.iter().map(value_to_f32_vec).collect())
}

/// Compute the sparse dot product between two sparse vectors (no storage access).
///
/// Each operand may be a `Value::SparseVector` or the structural
/// `{indices: [...], values: [...]}` `Value::Map` — the latter is how a sparse
/// param arrives at a scalar UDF, where the Arrow `Struct` is decoded without
/// schema context. A `NULL` operand propagates to `NULL` (3VL semantics,
/// matching [`eval_similar_to_pure`]). Non-overlapping term sets yield
/// `Value::Float(0.0)`.
///
/// This is the SPLADE/learned-sparse analogue of [`eval_similar_to_pure`]:
/// dot product is the canonical sparse similarity, so no normalization is
/// applied (higher means more similar, unbounded above).
///
/// # Errors
/// Returns an error if either non-null operand is neither a sparse vector nor a
/// well-formed `{indices, values}` map, or if its weights are non-finite.
pub fn eval_sparse_similar_to_pure(v1: &Value, v2: &Value) -> Result<Value> {
    if matches!(v1, Value::Null) || matches!(v2, Value::Null) {
        return Ok(Value::Null);
    }
    let a = value_to_sparse(v1)?;
    let b = value_to_sparse(v2)?;
    Ok(Value::Float(f64::from(uni_sparse_vector::ops::sparse_dot(
        &a, &b,
    ))))
}

/// Reconstruct a kernel [`uni_sparse_vector::SparseVector`] from either a
/// `Value::SparseVector` or a `{indices, values}` `Value::Map`.
fn value_to_sparse(v: &Value) -> Result<uni_sparse_vector::SparseVector> {
    match v {
        Value::SparseVector { indices, values } => {
            uni_sparse_vector::SparseVector::new(indices.clone(), values.clone())
                .map_err(|e| anyhow::anyhow!("sparse_similar_to: invalid sparse vector: {e}"))
        }
        Value::Map(m) => {
            let as_list = |key: &str| -> Result<&Vec<Value>> {
                match m.get(key) {
                    Some(Value::List(l)) => Ok(l),
                    _ => Err(anyhow::anyhow!(
                        "sparse_similar_to: map operand missing '{key}' list"
                    )),
                }
            };
            let indices: Vec<u32> = as_list("indices")?
                .iter()
                .map(|x| {
                    let i = x.as_i64().ok_or_else(|| {
                        anyhow::anyhow!("sparse_similar_to: 'indices' must be integers")
                    })?;
                    // A term id must fit in u32; reject negative or too-large
                    // values instead of silently wrapping them (e.g. -1 -> u32::MAX)
                    // into an unrelated term.
                    u32::try_from(i).map_err(|_| {
                        anyhow::anyhow!(
                            "sparse_similar_to: index {i} out of range for a sparse term id (0..=4294967295)"
                        )
                    })
                })
                .collect::<Result<_>>()?;
            let values: Vec<f32> = as_list("values")?
                .iter()
                .map(|x| x.as_f64().map(|f| f as f32))
                .collect::<Option<_>>()
                .ok_or_else(|| anyhow::anyhow!("sparse_similar_to: 'values' must be numbers"))?;
            // `from_pairs` canonicalizes (sort + sum) since a map carries no
            // ascending-order guarantee.
            uni_sparse_vector::SparseVector::from_pairs(indices.into_iter().zip(values).collect())
                .map_err(|e| anyhow::anyhow!("sparse_similar_to: invalid sparse map: {e}"))
        }
        _ => Err(anyhow::anyhow!(
            "sparse_similar_to arguments must be sparse vectors or {{indices, values}} maps"
        )),
    }
}

/// Compute the raw cosine similarity (in f64) between two equal-length vectors,
/// clamped to [-1, 1]. Returns 0 when either vector has zero magnitude.
///
/// Generic over the element type so both the f32 and f64 callers share one body;
/// arithmetic is always performed in f64 to preserve precision.
pub(crate) fn cosine_similarity_inner<T: Copy + Into<f64>>(
    a: &[T],
    b: &[T],
) -> Result<f64, SimilarToError> {
    if a.len() != b.len() {
        return Err(SimilarToError::DimensionMismatch {
            a: a.len(),
            b: b.len(),
        });
    }
    let mut dot = 0.0f64;
    let mut mag1 = 0.0f64;
    let mut mag2 = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let (x, y): (f64, f64) = (x.into(), y.into());
        dot += x * y;
        mag1 += x * x;
        mag2 += y * y;
    }
    let mag1 = mag1.sqrt();
    let mag2 = mag2.sqrt();
    if mag1 == 0.0 || mag2 == 0.0 {
        return Ok(0.0);
    }
    Ok((dot / (mag1 * mag2)).clamp(-1.0, 1.0))
}

/// Convert a Value to a numeric vector for vector operations.
///
/// Generic over the element type: `cast` maps the `f64` source value onto the
/// target representation (identity for `f64`, narrowing for `f32`). List elements
/// are read as full-precision `f64` before casting, while `Value::Vector` data is
/// already `f32` and is widened to `f64` first.
fn value_to_vec<T>(v: &Value, cast: impl Fn(f64) -> T) -> Result<Vec<T>, SimilarToError> {
    match v {
        Value::Vector(vec) => Ok(vec.iter().map(|&x| cast(x as f64)).collect()),
        Value::List(list) => list
            .iter()
            .map(|v| {
                v.as_f64()
                    .map(&cast)
                    .ok_or_else(|| SimilarToError::InvalidOption {
                        message: "vector element must be a number".to_string(),
                    })
            })
            .collect(),
        _ => Err(SimilarToError::InvalidVectorValue {
            actual: format!("{v:?}"),
        }),
    }
}

/// Convert a Value to a `Vec<f64>` for high-precision vector operations.
fn value_to_f64_vec(v: &Value) -> Result<Vec<f64>, SimilarToError> {
    value_to_vec(v, |f| f)
}

/// Convert a Value to a `Vec<f32>` for vector operations.
pub fn value_to_f32_vec(v: &Value) -> Result<Vec<f32>, SimilarToError> {
    value_to_vec(v, |f| f as f32)
}

/// Checks options against the sources: one weight per source, summing to
/// 1.0, and no rank fusion over several sources.
///
/// # Errors
///
/// [`SimilarToError::Option`] when `weights` has the wrong length or sum, or
/// `method: 'rrf'` is given with more than one source.
pub fn validate_options(opts: &SimilarToOptions, num_sources: usize) -> Result<(), SimilarToError> {
    if opts.method == FusionMethod::Rrf && num_sources > 1 {
        return Err(option_error(
            "method",
            OptionErrorKind::Invalid,
            format!(
                "option 'method' 'rrf' needs ranked lists, and similar_to scores one row at a time \
                 ({num_sources} sources here); use 'mean' (the default, equal weights), 'weighted' \
                 with 'weights', or CALL uni.search for rank fusion"
            ),
        ));
    }
    if let Some(ref weights) = opts.weights {
        if weights.len() != num_sources {
            let noun = if num_sources == 1 {
                "source"
            } else {
                "sources"
            };
            return Err(option_error(
                "weights",
                OptionErrorKind::Invalid,
                format!(
                    "option 'weights' has {} entries for {num_sources} {noun}; give one weight per source",
                    weights.len()
                ),
            ));
        }
        let sum: f32 = weights.iter().sum();
        if (sum - 1.0).abs() > 0.01 {
            return Err(option_error(
                "weights",
                OptionErrorKind::Invalid,
                format!("option 'weights' must sum to 1.0, got {sum}"),
            ));
        }
    }
    Ok(())
}

/// Refuses `fts_k` when no source is full-text: no BM25 score is computed.
///
/// # Errors
///
/// [`SimilarToError::Option`] when `fts_k` was given and `has_fts_source` is false.
pub fn check_fts_k_applies(
    opts: &SimilarToOptions,
    has_fts_source: bool,
) -> Result<(), SimilarToError> {
    if opts.fts_k.is_some() && !has_fts_source {
        return Err(option_error(
            "fts_k",
            OptionErrorKind::NotApplicable,
            "option 'fts_k' applies only to a full-text source, and no source of this call is \
             full-text; remove it"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Evaluates the storage-free form `similar_to(v1, v2 [, options])`.
///
/// For evaluators without schema or storage access (constant folding, the
/// Locy in-memory evaluator, the DataFusion UDF): both operands are vectors,
/// one pair, so the options are parsed and checked for one vector source.
///
/// # Errors
///
/// Arity other than 2 or 3, a refused option, or a scoring error.
pub fn eval_similar_to_pure_args<A: Borrow<Value>>(args: &[A]) -> Result<Value> {
    match args.len() {
        2 => {}
        3 => {
            let opts = parse_options(args[2].borrow())?;
            validate_options(&opts, 1)?;
            check_fts_k_applies(&opts, false)?;
        }
        count => return Err(SimilarToError::InvalidArity { count }.into()),
    }
    eval_similar_to_pure(args[0].borrow(), args[1].borrow())
}

/// Validate per-pair type compatibility.
///
/// Returns an error if a Vector query is paired with an FTS source,
/// or a String query is paired with a Vector source that has no embedding config.
pub fn validate_pair(
    source_type: &SourceType,
    query_is_vector: bool,
    query_is_string: bool,
    source_index: usize,
) -> Result<(), SimilarToError> {
    match source_type {
        SourceType::Fts if query_is_vector => Err(SimilarToError::TypeMismatch { source_index }),
        SourceType::Vector {
            has_embedding_config: false,
            ..
        } if query_is_string => Err(SimilarToError::NoEmbeddingConfig { source_index }),
        _ => Ok(()),
    }
}

/// Fuse multiple per-source scores into a single score.
pub fn fuse_scores(scores: &[f32], opts: &SimilarToOptions) -> Result<f32, SimilarToError> {
    if scores.len() == 1 {
        return Ok(scores[0]);
    }

    match opts.method {
        FusionMethod::Weighted => {
            let weights = opts.weights.as_ref().ok_or_else(|| {
                option_error(
                    "weights",
                    OptionErrorKind::Missing,
                    "option 'weights' is required with method 'weighted'".to_owned(),
                )
            })?;
            Ok(fusion::fuse_weighted_multi(scores, weights))
        }
        FusionMethod::Mean => Ok(fusion::fuse_mean(scores)),
        FusionMethod::Rrf => Err(option_error(
            "method",
            OptionErrorKind::Invalid,
            "option 'method' 'rrf' needs ranked lists; similar_to scores one row at a time"
                .to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn test_parse_options_default() {
        let opts = parse_options(&Value::Null).unwrap();
        assert_eq!(opts.method, FusionMethod::Mean);
        assert!((opts.fts_k() - 1.0).abs() < 1e-6);
        assert!(opts.weights.is_none());
    }

    #[test]
    fn test_maxsim_hand_computed() {
        // query = {e0, e1}; doc = {e0, [0.5,0.5]}. With Dot:
        //   q0=e0 -> max(e0·e0=1, e0·[.5,.5]=0.5) = 1.0
        //   q1=e1 -> max(e1·e0=0, e1·[.5,.5]=0.5) = 0.5
        // MaxSim = 1.5
        let query = vec![vec![1.0_f32, 0.0], vec![0.0_f32, 1.0]];
        let doc = vec![vec![1.0_f32, 0.0], vec![0.5_f32, 0.5]];
        let score = maxsim(&query, &doc, &DistanceMetric::Dot).unwrap();
        assert!((score - 1.5).abs() < 1e-6, "got {score}");
    }

    #[test]
    fn test_maxsim_edge_cases() {
        let metric = DistanceMetric::Cosine;
        // Empty query -> 0.
        assert_eq!(maxsim(&[], &[vec![1.0_f32, 0.0]], &metric).unwrap(), 0.0);
        // Empty doc -> every query token scores 0 -> 0.
        let empty_doc: Vec<Vec<f32>> = vec![];
        assert_eq!(
            maxsim(&[vec![1.0_f32, 0.0]], &empty_doc, &metric).unwrap(),
            0.0
        );
        // Dimension mismatch between a query token and a doc token -> error.
        let err = maxsim(&[vec![1.0_f32, 0.0]], &[vec![1.0_f32, 0.0, 0.0]], &metric);
        assert!(matches!(err, Err(SimilarToError::DimensionMismatch { .. })));
    }

    #[test]
    fn test_maxsim_metric_changes_score() {
        // Non-unit vectors so Dot and Cosine diverge: q=[2,0], d=[3,0].
        //   Dot    = 2*3 = 6.0
        //   Cosine = (2*3) / (|2|*|3|) = 1.0
        let q = vec![vec![2.0_f32, 0.0]];
        let d = vec![vec![3.0_f32, 0.0]];
        let dot = maxsim(&q, &d, &DistanceMetric::Dot).unwrap();
        let cos = maxsim(&q, &d, &DistanceMetric::Cosine).unwrap();
        assert!((dot - 6.0).abs() < 1e-6, "dot got {dot}");
        assert!((cos - 1.0).abs() < 1e-6, "cosine got {cos}");
    }

    #[test]
    fn test_parse_options_weighted() {
        let mut map = HashMap::new();
        map.insert("method".to_string(), Value::String("weighted".to_string()));
        map.insert(
            "weights".to_string(),
            Value::List(vec![Value::Float(0.7), Value::Float(0.3)]),
        );
        let opts = parse_options(&Value::Map(map)).unwrap();
        assert_eq!(opts.method, FusionMethod::Weighted);
        let weights = opts.weights.unwrap();
        assert!((weights[0] - 0.7).abs() < 1e-6);
        assert!((weights[1] - 0.3).abs() < 1e-6);
    }

    #[test]
    fn test_parse_options_rrf_with_k_refused() {
        // `k` was parsed and never read: similar_to never ranks.
        let mut map = HashMap::new();
        map.insert("method".to_string(), Value::String("rrf".to_string()));
        map.insert("k".to_string(), Value::Int(30));
        let err = parse_options(&Value::Map(map)).unwrap_err().to_string();
        assert!(
            err.contains("option 'k' applies only to rank fusion"),
            "{err}"
        );
    }

    #[test]
    fn test_parse_options_refuses_inputs_that_were_ignored() {
        let refused = |entries: Vec<(&str, Value)>, needle: &str| {
            let map: HashMap<String, Value> = entries
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect();
            let err = parse_options(&Value::Map(map)).unwrap_err().to_string();
            assert!(err.starts_with("InvalidOption: similar_to: "), "{err}");
            assert!(err.contains(needle), "{needle}: {err}");
        };
        let weights = || Value::List(vec![Value::Float(0.9), Value::Float(0.1)]);
        refused(
            vec![("weights", weights())],
            "applies only to method 'weighted'",
        );
        refused(
            vec![
                ("method", Value::String("rrf".into())),
                ("weights", weights()),
            ],
            "applies only to method 'weighted'",
        );
        refused(
            vec![("metod", Value::String("weighted".into()))],
            "unknown option 'metod'",
        );
        refused(
            vec![("method", Value::String("weighted".into()))],
            "'weights' is required",
        );
        refused(vec![("fts_k", Value::Float(0.0))], "fts_k");
        refused(vec![("fts_k", Value::Float(-1.0))], "fts_k");
        refused(
            vec![
                ("method", Value::String("weighted".into())),
                (
                    "weights",
                    Value::List(vec![Value::Float(0.5), Value::String("x".into())]),
                ),
            ],
            "weights",
        );
        let err = parse_options(&Value::String("rrf".into()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("must be a map"), "{err}");
    }

    #[test]
    fn test_pure_args_checks_arity_and_options() {
        let v = || Value::List(vec![Value::Float(1.0), Value::Float(0.0)]);
        assert!(eval_similar_to_pure_args(&[v(), v()]).is_ok());
        assert!(eval_similar_to_pure_args(&[v(), v(), Value::Null]).is_ok());
        let four = eval_similar_to_pure_args(&[v(), v(), Value::Null, Value::Null]);
        assert!(four.unwrap_err().to_string().contains("2 or 3 arguments"));
        let mut bogus = HashMap::new();
        bogus.insert("method".to_string(), Value::String("bogus".into()));
        let err = eval_similar_to_pure_args(&[v(), v(), Value::Map(bogus)]).unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
        // fts_k with two vector operands: no BM25 score exists to tune.
        let mut fts_k = HashMap::new();
        fts_k.insert("fts_k".to_string(), Value::Float(2.0));
        let err = eval_similar_to_pure_args(&[v(), v(), Value::Map(fts_k)]).unwrap_err();
        assert!(err.to_string().contains("full-text"), "{err}");
    }

    #[test]
    fn test_parse_options_fts_k() {
        let mut map = HashMap::new();
        map.insert("fts_k".to_string(), Value::Float(2.0));
        let opts = parse_options(&Value::Map(map)).unwrap();
        assert!((opts.fts_k() - 2.0).abs() < 1e-6);
    }

    #[test]
    fn test_parse_options_invalid_method() {
        let mut map = HashMap::new();
        map.insert("method".to_string(), Value::String("invalid".to_string()));
        assert!(parse_options(&Value::Map(map)).is_err());
    }

    #[test]
    fn test_cosine_similarity_identical() {
        let v = vec![1.0, 0.0, 0.0];
        let sim = cosine_similarity(&v, &v).unwrap();
        assert!((sim - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_cosine_similarity_orthogonal() {
        let a = vec![1.0, 0.0];
        let b = vec![0.0, 1.0];
        let sim = cosine_similarity(&a, &b).unwrap();
        assert!((sim - 0.0).abs() < 1e-6);
    }

    #[test]
    fn test_cosine_similarity_opposite() {
        let a = vec![1.0, 0.0];
        let b = vec![-1.0, 0.0];
        let sim = cosine_similarity(&a, &b).unwrap();
        assert!((sim - (-1.0)).abs() < 1e-6);
    }

    #[test]
    fn test_cosine_similarity_dimension_mismatch() {
        let a = vec![1.0, 0.0];
        let b = vec![1.0, 0.0, 0.0];
        assert!(cosine_similarity(&a, &b).is_err());
    }

    #[test]
    fn test_normalize_bm25() {
        assert!((normalize_bm25(0.0, 1.0) - 0.0).abs() < 1e-6);
        assert!((normalize_bm25(1.0, 1.0) - 0.5).abs() < 1e-6);
        assert!((normalize_bm25(9.0, 1.0) - 0.9).abs() < 1e-6);
        assert!((normalize_bm25(99.0, 1.0) - 0.99).abs() < 1e-4);
    }

    #[test]
    fn test_normalize_bm25_custom_k() {
        assert!((normalize_bm25(2.0, 2.0) - 0.5).abs() < 1e-6);
    }

    #[test]
    fn test_eval_similar_to_pure() {
        let v1 = Value::List(vec![Value::Float(1.0), Value::Float(0.0)]);
        let v2 = Value::List(vec![Value::Float(1.0), Value::Float(0.0)]);
        let result = eval_similar_to_pure(&v1, &v2).unwrap();
        match result {
            Value::Float(f) => assert!((f - 1.0).abs() < 1e-6),
            _ => panic!("Expected Float"),
        }
    }

    #[test]
    fn test_eval_similar_to_pure_vector_type() {
        let v1 = Value::Vector(vec![1.0, 0.0]);
        let v2 = Value::Vector(vec![0.0, 1.0]);
        let result = eval_similar_to_pure(&v1, &v2).unwrap();
        match result {
            Value::Float(f) => assert!((f - 0.0).abs() < 1e-6),
            _ => panic!("Expected Float"),
        }
    }

    /// Two stored (f32) vectors with an exact cosine of 0.8 score exactly
    /// 0.8 — not 0.8 rounded to f32, which exceeds 0.8.
    #[test]
    fn test_eval_similar_to_pure_vector_type_keeps_f64() {
        let v1 = Value::Vector(vec![3.0, 4.0]);
        let v2 = Value::Vector(vec![0.0, 1.0]);
        assert_eq!(eval_similar_to_pure(&v1, &v2).unwrap(), Value::Float(0.8));
    }

    /// Two multi-vectors score by MaxSim, the second operand being the query.
    #[test]
    fn test_eval_similar_to_pure_multivector_is_maxsim() {
        let tok = |x: f32, y: f32| Value::Vector(vec![x, y]);
        let doc = Value::List(vec![tok(1.0, 0.0), tok(0.0, 1.0)]);
        let query = Value::List(vec![tok(1.0, 0.0), tok(0.0, 1.0), tok(1.0, 0.0)]);
        // Every query token finds an exact match: 1 + 1 + 1.
        assert_eq!(
            eval_similar_to_pure(&doc, &query).unwrap(),
            Value::Float(3.0)
        );
        // Reversed, the two-token operand is the query: 1 + 1.
        assert_eq!(
            eval_similar_to_pure(&query, &doc).unwrap(),
            Value::Float(2.0)
        );
    }

    #[test]
    fn test_validate_options_weights_length() {
        let opts = SimilarToOptions {
            weights: Some(vec![0.5]),
            ..Default::default()
        };
        assert!(validate_options(&opts, 2).is_err());
    }

    #[test]
    fn test_validate_options_weights_sum() {
        let opts = SimilarToOptions {
            weights: Some(vec![0.5, 0.3]),
            ..Default::default()
        };
        assert!(validate_options(&opts, 2).is_err());
    }

    #[test]
    fn test_validate_options_ok() {
        let opts = SimilarToOptions {
            weights: Some(vec![0.7, 0.3]),
            ..Default::default()
        };
        assert!(validate_options(&opts, 2).is_ok());
    }

    #[test]
    fn test_validate_pair_fts_vector_query() {
        assert!(validate_pair(&SourceType::Fts, true, false, 0).is_err());
    }

    #[test]
    fn test_validate_pair_vector_string_no_embed() {
        let st = SourceType::Vector {
            metric: DistanceMetric::Cosine,
            has_embedding_config: false,
        };
        assert!(validate_pair(&st, false, true, 0).is_err());
    }

    #[test]
    fn test_validate_pair_vector_string_with_embed() {
        let st = SourceType::Vector {
            metric: DistanceMetric::Cosine,
            has_embedding_config: true,
        };
        assert!(validate_pair(&st, false, true, 0).is_ok());
    }

    #[test]
    fn test_validate_pair_vector_vector() {
        let st = SourceType::Vector {
            metric: DistanceMetric::Cosine,
            has_embedding_config: false,
        };
        assert!(validate_pair(&st, true, false, 0).is_ok());
    }

    #[test]
    fn test_validate_pair_fts_string() {
        assert!(validate_pair(&SourceType::Fts, false, true, 0).is_ok());
    }

    #[test]
    fn test_fuse_scores_single() {
        let opts = SimilarToOptions::default();
        let score = fuse_scores(&[0.8], &opts).unwrap();
        assert!((score - 0.8).abs() < 1e-6);
    }

    #[test]
    fn test_fuse_scores_weighted() {
        let opts = SimilarToOptions {
            method: FusionMethod::Weighted,
            weights: Some(vec![0.7, 0.3]),
            ..Default::default()
        };
        let score = fuse_scores(&[0.8, 0.6], &opts).unwrap();
        assert!((score - 0.74).abs() < 1e-6);
    }

    #[test]
    fn test_fuse_scores_default_is_mean() {
        let opts = SimilarToOptions::default();
        let score = fuse_scores(&[0.8, 0.6], &opts).unwrap();
        // Equal weights, as the old RRF fallback computed: (0.8 + 0.6) / 2 = 0.7
        assert!((score - 0.7).abs() < 1e-6);
    }

    #[test]
    fn test_rrf_over_several_sources_refused() {
        let mut map = HashMap::new();
        map.insert("method".to_string(), Value::String("rrf".to_string()));
        let opts = parse_options(&Value::Map(map)).unwrap();
        assert!(
            validate_options(&opts, 1).is_ok(),
            "one source: nothing to fuse"
        );
        let err = validate_options(&opts, 2).unwrap_err().to_string();
        assert!(err.contains("'rrf' needs ranked lists"), "{err}");
        assert!(fuse_scores(&[0.8, 0.6], &opts).is_err());
    }

    // -----------------------------------------------------------------------
    // score_vectors() tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_score_vectors_cosine_identical() {
        let v = vec![1.0, 0.0, 0.0];
        let score = score_vectors(&v, &v, &DistanceMetric::Cosine).unwrap();
        assert!((score - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_score_vectors_cosine_matches_raw() {
        // score_vectors with Cosine delegates to cosine_similarity
        let a = vec![1.0, 0.0, 0.0];
        let b = vec![0.8, 0.6, 0.0];
        let raw = cosine_similarity(&a, &b).unwrap();
        let scored = score_vectors(&a, &b, &DistanceMetric::Cosine).unwrap();
        assert!((raw - scored).abs() < 1e-6);
    }

    #[test]
    fn test_score_vectors_l2() {
        // [1,0,0] vs [0,1,0]: L2 squared distance = 2, score = 1/(1+2) ≈ 0.333
        let a = vec![1.0, 0.0, 0.0];
        let b = vec![0.0, 1.0, 0.0];
        let score = score_vectors(&a, &b, &DistanceMetric::L2).unwrap();
        assert!((score - 1.0 / 3.0).abs() < 1e-5);
    }

    #[test]
    fn test_score_vectors_l2_identical() {
        let v = vec![1.0, 0.0, 0.0];
        let score = score_vectors(&v, &v, &DistanceMetric::L2).unwrap();
        assert!((score - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_score_vectors_dot() {
        // [1,0,0] dot [0.8,0.6,0] = 0.8
        let a = vec![1.0, 0.0, 0.0];
        let b = vec![0.8, 0.6, 0.0];
        let score = score_vectors(&a, &b, &DistanceMetric::Dot).unwrap();
        assert!((score - 0.8).abs() < 1e-6);
    }

    #[test]
    fn test_score_vectors_dot_identical() {
        let v = vec![1.0, 0.0, 0.0];
        let score = score_vectors(&v, &v, &DistanceMetric::Dot).unwrap();
        assert!((score - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_score_vectors_dimension_mismatch() {
        let a = vec![1.0, 0.0];
        let b = vec![1.0, 0.0, 0.0];
        assert!(score_vectors(&a, &b, &DistanceMetric::Cosine).is_err());
    }

    /// The binary metrics have no float distance. `score_vectors` reaches the
    /// panic in `compute_distance` for them, and must go on doing so.
    #[test]
    #[should_panic(expected = "binary-vector metric")]
    fn test_score_vectors_binary_metric_panics() {
        let _ = score_vectors(&[1.0, 0.0], &[1.0, 0.0], &DistanceMetric::Hamming);
    }

    fn f32_column(rows: Vec<Option<Vec<f32>>>, width: i32) -> arrow_array::ArrayRef {
        std::sync::Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.into_iter()
                    .map(|r| r.map(|v| v.into_iter().map(Some).collect::<Vec<_>>())),
                width,
            ),
        )
    }

    #[test]
    fn f32_rows_reads_a_column_in_place() {
        let column = f32_column(
            vec![
                Some(vec![1.0, 2.0]),
                None,
                Some(vec![3.0, 4.0]),
                Some(vec![5.0, 6.0]),
            ],
            2,
        );
        let rows = F32Rows::try_new(&ColumnarValue::Array(column.clone())).unwrap();
        assert!(rows.is_array());
        assert_eq!(rows.width(), 2);
        assert_eq!(rows.row(0), Some(&[1.0, 2.0][..]));
        assert_eq!(rows.row(1), None);
        assert_eq!(rows.row(3), Some(&[5.0, 6.0][..]));

        // A slice keeps the parent's buffer; its rows are its own.
        let sliced = F32Rows::try_new(&ColumnarValue::Array(column.slice(1, 3))).unwrap();
        assert_eq!(sliced.row(0), None);
        assert_eq!(sliced.row(1), Some(&[3.0, 4.0][..]));
        assert_eq!(sliced.row(2), Some(&[5.0, 6.0][..]));
    }

    #[test]
    fn f32_rows_scalar_answers_every_row() {
        let column = f32_column(vec![Some(vec![7.0, 8.0])], 2);
        let scalar =
            ScalarValue::FixedSizeList(std::sync::Arc::new(column.as_fixed_size_list().clone()));
        let rows = F32Rows::try_new(&ColumnarValue::Scalar(scalar)).unwrap();
        assert!(!rows.is_array());
        assert_eq!(rows.row(0), Some(&[7.0, 8.0][..]));
        assert_eq!(rows.row(41), Some(&[7.0, 8.0][..]));
    }

    #[test]
    fn f32_rows_takes_only_float32_vectors() {
        let floats: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::Float64Array::from(vec![1.0, 2.0]));
        assert!(F32Rows::try_new(&ColumnarValue::Array(floats)).is_none());
        let wide: arrow_array::ArrayRef =
            std::sync::Arc::new(FixedSizeListArray::from_iter_primitive::<
                arrow_array::types::Float64Type,
                _,
                _,
            >(vec![Some(vec![Some(1.0), Some(2.0)])], 2));
        assert!(F32Rows::try_new(&ColumnarValue::Array(wide)).is_none());
        assert!(
            F32Rows::try_new(&ColumnarValue::Scalar(ScalarValue::Float64(Some(1.0)))).is_none()
        );
    }
}
