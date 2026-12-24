// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Custom `PhysicalExpr` for `similar_to()` within DataFusion.
//!
//! Evaluates unified similarity scoring (vector cosine, FTS/BM25,
//! auto-embed, multi-source fusion) as a columnar expression,
//! replacing the row-by-row fallback executor path.

use crate::query::df_graph::GraphExecutionContext;
use crate::query::similar_to::{
    F32Rows, SimilarToOptions, as_multivector, check_fts_k_applies, eval_sparse_similar_to_pure,
    fuse_scores, maxsim, normalize_bm25, parse_options, score_vectors, validate_options,
    value_to_f32_vec,
};
use crate::query::statement_scope::StatementScope;
use arrow_array::builder::Float64Builder;
use arrow_array::{Array, UInt64Array};
use arrow_schema::{DataType, Schema};
use datafusion::common::Result as DFResult;
use datafusion::physical_plan::{ColumnarValue, DisplayAs, DisplayFormatType, PhysicalExpr};
use std::collections::HashMap;
use std::sync::Arc;
use uni_common::Value;
use uni_common::core::id::Vid;
use uni_common::core::schema::{DistanceMetric, IndexDefinition, Schema as UniSchema};

/// Physical expression that evaluates `similar_to(sources, queries [, options])`.
///
/// Handles all scoring modes within DataFusion's columnar execution:
/// - Vector + Vector → similarity by the index's metric
/// - Vector + String → the text embedded, then as above
/// - String + String → full-text search, then the row's own score
/// - Multi-source → score each pair, fuse by mean or weighted sum
///
/// Everything is decided per row: its operands choose the mode, its node's
/// labels the index, and its query the text searched for. A text that repeats
/// within a batch is embedded, or searched for, once.
pub(crate) struct SimilarToExecExpr {
    /// Compiled child expressions for each source (1 for single, N for multi-source).
    source_children: Vec<Arc<dyn PhysicalExpr>>,
    /// Compiled child expressions for each query (1 for single, N for multi-source).
    query_children: Vec<Arc<dyn PhysicalExpr>>,
    /// Optional compiled expression for options map (3rd arg).
    options_child: Option<Arc<dyn PhysicalExpr>>,
    /// Graph execution context (storage + xervo runtime).
    graph_ctx: Arc<GraphExecutionContext>,
    /// What each source reads, one per entry of `source_children`.
    sources: Vec<SourceProperty>,
}

/// The property a source of `similar_to` reads, when it reads one.
///
/// Both names are `None` for any other expression, a property of a property
/// included: no index covers those.
#[derive(Clone, Debug, Default)]
pub(crate) struct SourceProperty {
    /// The variable, `d` in `d.content`.
    pub(crate) variable: Option<String>,
    /// The property, `content` in `d.content`.
    pub(crate) property: Option<String>,
    /// A label the pattern gives the variable. Some rows may carry another
    /// one instead (`d:A|B`), so it is a preference among the row's labels.
    pub(crate) label: Option<String>,
}

impl SimilarToExecExpr {
    pub(crate) fn new(
        source_children: Vec<Arc<dyn PhysicalExpr>>,
        query_children: Vec<Arc<dyn PhysicalExpr>>,
        options_child: Option<Arc<dyn PhysicalExpr>>,
        graph_ctx: Arc<GraphExecutionContext>,
        sources: Vec<SourceProperty>,
    ) -> Self {
        debug_assert_eq!(source_children.len(), sources.len(), "one per source");
        Self {
            source_children,
            query_children,
            options_child,
            graph_ctx,
            sources,
        }
    }
}

impl std::fmt::Debug for SimilarToExecExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimilarToExecExpr")
            .field("sources", &self.sources)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for SimilarToExecExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "similar_to(<{} sources>)", self.source_children.len())
    }
}

impl PartialEq<dyn PhysicalExpr> for SimilarToExecExpr {
    fn eq(&self, _other: &dyn PhysicalExpr) -> bool {
        false
    }
}

impl PartialEq for SimilarToExecExpr {
    fn eq(&self, _other: &Self) -> bool {
        false
    }
}

impl Eq for SimilarToExecExpr {}

impl std::hash::Hash for SimilarToExecExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        "SimilarToExecExpr".hash(state);
    }
}

impl DisplayAs for SimilarToExecExpr {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self)
    }
}

fn undecodable(cause: &dyn std::fmt::Display) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution(format!(
        "similar_to: an argument failed to decode: {cause}"
    ))
}

/// Convert a `ColumnarValue` to a `Value` for a given row.
fn columnar_value_to_value(
    cv: &ColumnarValue,
    _batch: &arrow_array::RecordBatch,
    row: usize,
) -> DFResult<Value> {
    match cv {
        ColumnarValue::Array(arr) => arrow_to_value_at(arr.as_ref(), row),
        ColumnarValue::Scalar(sv) => arrow_to_value_at(sv.to_array_of_size(1)?.as_ref(), 0),
    }
}

/// Extract a `Value` from an Arrow array at the given row index.
///
/// Handles the main types we expect from similar_to arguments:
/// LargeBinary (CypherValue), Float64, Utf8, UInt64, Int64, and lists.
///
/// # Errors
///
/// A value that does not decode: read as NULL it scored as "no value".
fn arrow_to_value_at(col: &dyn Array, row: usize) -> DFResult<Value> {
    use arrow_array::*;

    if col.is_null(row) {
        return Ok(Value::Null);
    }

    Ok(match col.data_type() {
        DataType::LargeBinary => {
            let bytes = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(row);
            if bytes.is_empty() {
                Value::Null
            } else {
                uni_common::cypher_value_codec::decode(bytes).map_err(|e| undecodable(&e))?
            }
        }
        DataType::Float64 => Value::Float(
            col.as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Float32 => Value::Float(
            col.as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(row) as f64,
        ),
        DataType::Utf8 => Value::String(
            col.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        DataType::LargeUtf8 => Value::String(
            col.as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        // `Utf8View`: a distinct Arrow type DataFusion 54 returns from more and
        // more string functions. Unmatched, it lands on the `Value::Null` arm.
        DataType::Utf8View => Value::String(
            col.as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        DataType::Int64 => Value::Int(
            col.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(row),
        ),
        // An engine `UInt64` is an identity: its bits, not a value (see `Value::from_id_bits`).
        DataType::UInt64 => Value::from_id_bits(
            col.as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(row),
        ),
        DataType::FixedSizeList(_, _) => {
            let fsl = col.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let values = fsl.value(row);
            if let Some(f32_arr) = values.as_any().downcast_ref::<Float32Array>() {
                Value::Vector((0..f32_arr.len()).map(|i| f32_arr.value(i)).collect())
            } else if let Some(f64_arr) = values.as_any().downcast_ref::<Float64Array>() {
                Value::Vector(
                    (0..f64_arr.len())
                        .map(|i| f64_arr.value(i) as f32)
                        .collect(),
                )
            } else {
                Value::Null
            }
        }
        DataType::LargeList(_) => {
            let values = col
                .as_any()
                .downcast_ref::<LargeListArray>()
                .unwrap()
                .value(row);
            Value::List(
                (0..values.len())
                    .map(|i| arrow_to_value_at(values.as_ref(), i))
                    .collect::<DFResult<_>>()?,
            )
        }
        DataType::List(_) => {
            let values = col.as_any().downcast_ref::<ListArray>().unwrap().value(row);
            Value::List(
                (0..values.len())
                    .map(|i| arrow_to_value_at(values.as_ref(), i))
                    .collect::<DFResult<_>>()?,
            )
        }
        // Same boundary as the other query-side decoders: an entity struct
        // decodes to its native form rather than a second encoding of it.
        _ => uni_store::storage::arrow_convert::arrow_to_value(col, row, None)
            .map_err(|e| undecodable(&e))?,
    })
}

/// One source's score for one row, before fusion.
#[derive(Clone, Copy, Debug)]
enum RowScore {
    /// The source or the query is NULL, and so is the row's result.
    Null,
    /// Scored.
    Done(f32),
}

/// A text to embed, and the rows waiting for its vector.
struct EmbedRequest {
    /// The model alias, and the prefix its queries take.
    model: (String, Option<String>),
    text: String,
    /// `(row, source, metric)`.
    rows: Vec<(usize, usize, DistanceMetric)>,
}

/// A full-text search, and the rows whose score it holds.
struct SearchRequest {
    label: String,
    property: String,
    text: String,
    /// `(row, source, vertex)`.
    rows: Vec<(usize, usize, Vid)>,
}

/// Scoring mode for a single (source, query) pair.
enum ScoringMode {
    /// Both are vectors → metric-aware similarity per-row.
    Vector,
    /// Source is a vector, query is a string → embed it, then metric-aware per-row.
    AutoEmbed(String),
    /// Both are strings → full-text search, then the row's vertex looked up.
    Fts(String),
    /// Both are sparse vectors → dot product per-row.
    Sparse,
    /// Both are multi-vectors (lists of vectors) → MaxSim per-row: each query
    /// token's best match in the document, summed.
    MultiVector,
    /// Source or query is NULL → the row's result is NULL (no scoring/fusion).
    Null,
}

/// Parses and checks a constant options argument at plan time.
///
/// A literal or parameter map evaluates without input rows, so a refused
/// option fails the query when it is planned, even when no row reaches
/// `similar_to`. An options expression that reads columns cannot be
/// evaluated here and is checked per batch instead.
///
/// # Errors
///
/// The refusal from `parse_options` / `validate_options`.
pub(crate) fn check_constant_options(
    options_child: &Arc<dyn PhysicalExpr>,
    num_sources: usize,
) -> Result<(), crate::query::similar_to::SimilarToError> {
    let empty = Arc::new(Schema::empty());
    let Ok(batch) = arrow_array::RecordBatch::try_new_with_options(
        empty,
        vec![],
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
    ) else {
        return Ok(());
    };
    let Ok(cv) = options_child.evaluate(&batch) else {
        return Ok(());
    };
    let Ok(opts) = columnar_value_to_value(&cv, &batch, 0) else {
        return Ok(());
    };
    let opts = parse_options(&opts)?;
    validate_options(&opts, num_sources)
}

impl PhysicalExpr for SimilarToExecExpr {
    fn data_type(&self, _input_schema: &Schema) -> datafusion::error::Result<DataType> {
        Ok(DataType::Float64)
    }

    fn nullable(&self, _input_schema: &Schema) -> datafusion::error::Result<bool> {
        Ok(true)
    }

    fn evaluate(
        &self,
        batch: &arrow_array::RecordBatch,
    ) -> datafusion::error::Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        let num_sources = self.source_children.len();

        // 1. Evaluate all child expressions to ColumnarValues
        let source_cvs: Vec<_> = self
            .source_children
            .iter()
            .map(|c| c.evaluate(batch))
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        let query_cvs: Vec<_> = self
            .query_children
            .iter()
            .map(|c| c.evaluate(batch))
            .collect::<datafusion::error::Result<Vec<_>>>()?;

        let labels = RowLabels::new(batch, &self.sources);
        let schema = self.graph_ctx.storage().schema_manager().schema();

        // Two stored vectors and no options: score from the Arrow buffers.
        if num_sources == 1
            && self.options_child.is_none()
            && let Some(scores) = {
                let metrics = MetricRule::new(&schema, &self.sources[0]);
                score_fixed_size_lists(&source_cvs[0], &query_cvs[0], num_rows, |row| {
                    metrics.of_row(|| labels.of(0, row))
                })
            }
        {
            return scores.map(ColumnarValue::Array);
        }

        // 2. Parse options from the options child (if present)
        let opts = if let Some(ref opts_child) = self.options_child {
            let opts_cv = opts_child.evaluate(batch)?;
            // One options map governs the whole call: a map that varies by
            // row would have every row but the first ignored, so refuse it.
            let opts_val = columnar_value_to_value(&opts_cv, batch, 0)?;
            let mut varies = false;
            for r in 1..num_rows {
                varies |= columnar_value_to_value(&opts_cv, batch, r)? != opts_val;
            }
            if varies {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "similar_to options: {}",
                    uni_common::options::OptionError::new(
                        crate::query::similar_to::OPTIONS_CONTEXT,
                        None,
                        uni_common::options::OptionErrorKind::Invalid,
                        "the options map differs between rows; pass one map (a literal or a \
                         parameter) for the whole call",
                    )
                )));
            }
            parse_options(&opts_val).map_err(|e| {
                crate::typed_error::df_error_with(format!("similar_to options: {}", e), e)
            })?
        } else {
            SimilarToOptions::default()
        };

        validate_options(&opts, num_sources)
            .map_err(|e| crate::typed_error::df_error_with(format!("similar_to: {}", e), e))?;

        // 3. Score every pair that needs nothing but its operands, and collect
        // what the others need: texts to embed and full-text searches.
        let err = |context: &'static str| {
            move |e: String| crate::typed_error::df_error_with(format!("{context}: {e}"), e)
        };
        let mut scores = vec![vec![RowScore::Null; num_sources]; num_rows];
        let mut embeds: Vec<EmbedRequest> = Vec::new();
        let mut searches: Vec<SearchRequest> = Vec::new();
        let mut embed_index: HashMap<((String, Option<String>), String), usize> = HashMap::new();
        let mut search_index: HashMap<(usize, String, String), usize> = HashMap::new();
        // Whether some pair of the source was compared at all, and by text.
        let mut compared = vec![false; num_sources];
        let mut full_text = false;

        for (i, source) in self.sources.iter().enumerate() {
            let metrics = MetricRule::new(&schema, source);
            let vids = source
                .variable
                .as_ref()
                .and_then(|var| batch.column_by_name(&format!("{var}._vid")))
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>());
            for (row, row_scores) in scores.iter_mut().enumerate() {
                let source_value = columnar_value_to_value(&source_cvs[i], batch, row)?;
                let query = columnar_value_to_value(&query_cvs[i], batch, row)?;
                let mode =
                    determine_scoring_mode(&source_value, &query).map_err(err("similar_to"))?;
                compared[i] |= !matches!(mode, ScoringMode::Null);
                let metric = || metrics.of_row(|| labels.of(i, row));
                let score = match mode {
                    ScoringMode::Null => continue,
                    ScoringMode::Vector => {
                        score_vectors_from_values(&source_value, &query, &metric()?)
                            .map_err(err("similar_to vector"))?
                    }
                    ScoringMode::Sparse => score_sparse_from_values(&source_value, &query)
                        .map_err(err("similar_to sparse"))?,
                    ScoringMode::MultiVector => {
                        score_multivector_from_values(&source_value, &query, &metric()?)
                            .map_err(err("similar_to multi-vector"))?
                    }
                    ScoringMode::AutoEmbed(text) => {
                        let model = embedding_model(&schema, source, labels.of(i, row)?)?;
                        let key = (model, text);
                        let at = *embed_index.entry(key).or_insert_with_key(|(model, text)| {
                            embeds.push(EmbedRequest {
                                model: model.clone(),
                                text: text.clone(),
                                rows: Vec::new(),
                            });
                            embeds.len() - 1
                        });
                        embeds[at].rows.push((row, i, metric()?));
                        continue;
                    }
                    ScoringMode::Fts(text) => {
                        full_text = true;
                        let (label, property) =
                            full_text_index(&schema, source, labels.of(i, row)?)?;
                        let vid = vids.filter(|v| !v.is_null(row)).ok_or_else(|| {
                            datafusion::error::DataFusionError::Execution(format!(
                                "similar_to: the vertex '{property}' is read from is not \
                                 known here, so its full-text score cannot be looked up; \
                                 call similar_to where the node itself is in scope"
                            ))
                        })?;
                        // One source reads one property.
                        let key = (i, label.clone(), text.clone());
                        let at = *search_index.entry(key).or_insert_with(|| {
                            searches.push(SearchRequest {
                                label,
                                property,
                                text,
                                rows: Vec::new(),
                            });
                            searches.len() - 1
                        });
                        searches[at].rows.push((row, i, Vid::from(vid.value(row))));
                        continue;
                    }
                };
                row_scores[i] = RowScore::Done(score);
            }
        }

        // `fts_k` tunes BM25 only. Refuse it when every source was compared
        // and none by text (an all-NULL source leaves that unknown).
        if compared.iter().all(|c| *c) {
            check_fts_k_applies(&opts, full_text).map_err(|e| {
                crate::typed_error::df_error_with(format!("similar_to options: {e}"), e)
            })?;
        }

        // 4. Embed and search on a dedicated thread, following the
        // `ExistsExecExpr` pattern.
        if !embeds.is_empty() || !searches.is_empty() {
            let vectors = StatementScope::of(&self.graph_ctx)
                .on_thread(|| {
                    // The process-wide runtime, not one built per call: state this
                    // work first creates (Lance index readers and their I/O loop)
                    // is cached beyond the call and bound to its runtime (#290).
                    let rt = uni_store::runtime::io_runtime::io_runtime().map_err(|e| {
                        crate::typed_error::df_error_with(
                            format!("Failed to get runtime for similar_to: {e}"),
                            e,
                        )
                    })?;
                    rt.block_on(async {
                        // One search's hits are read and dropped before the
                        // next runs: each may list the whole label.
                        for search in &searches {
                            let hits = fts_search_batch(&self.graph_ctx, search, opts.fts_k());
                            let hits = hits.await?;
                            for &(row, i, vid) in &search.rows {
                                // A document that shares no term with the query.
                                let score = hits.get(&vid).copied().unwrap_or(0.0);
                                scores[row][i] = RowScore::Done(score);
                            }
                        }
                        embed_texts(&self.graph_ctx, &embeds).await
                    })
                })
                .unwrap_or_else(|_| {
                    Err(datafusion::error::DataFusionError::Execution(
                        "similar_to precomputation thread panicked".to_string(),
                    ))
                })?;
            for (request, vector) in embeds.iter().zip(&vectors) {
                for (row, i, metric) in &request.rows {
                    let source = columnar_value_to_value(&source_cvs[*i], batch, *row)?;
                    let score = score_vectors_precomputed(&source, vector, metric)
                        .map_err(err("similar_to auto-embed"))?;
                    scores[*row][*i] = RowScore::Done(score);
                }
            }
        }

        // 5. Fuse. NULL propagates: a NULL source or query makes the whole
        // row's similarity NULL.
        let mut builder = Float64Builder::with_capacity(num_rows);
        for row in scores {
            let known: Option<Vec<f32>> = row
                .into_iter()
                .map(|score| match score {
                    RowScore::Done(score) => Some(score),
                    RowScore::Null => None,
                })
                .collect();
            let Some(known) = known else {
                builder.append_null();
                continue;
            };
            let fused = fuse_scores(&known, &opts).map_err(|e| {
                crate::typed_error::df_error_with(format!("similar_to fusion: {e}"), e)
            })?;
            builder.append_value(fused as f64);
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.source_children
            .iter()
            .chain(&self.query_children)
            .chain(self.options_child.iter())
            .collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion::error::Result<Arc<dyn PhysicalExpr>> {
        let ns = self.source_children.len();
        let nq = self.query_children.len();
        let has_opts = self.options_child.is_some();
        let expected = ns + nq + if has_opts { 1 } else { 0 };
        if children.len() != expected {
            return Err(datafusion::error::DataFusionError::Plan(format!(
                "SimilarToExecExpr expected {} children, got {}",
                expected,
                children.len()
            )));
        }
        let source_children = children[..ns].to_vec();
        let query_children = children[ns..ns + nq].to_vec();
        let options_child = if has_opts {
            Some(children[ns + nq].clone())
        } else {
            None
        };
        Ok(Arc::new(SimilarToExecExpr::new(
            source_children,
            query_children,
            options_child,
            self.graph_ctx.clone(),
            self.sources.clone(),
        )))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self)
    }
}

// ---------------------------------------------------------------------------
// Scoring helpers
// ---------------------------------------------------------------------------

/// How one row's source and query compare.
fn determine_scoring_mode(source: &Value, query: &Value) -> Result<ScoringMode, String> {
    // NULL propagates: a NULL source or query yields a NULL score, never an
    // error.
    if matches!(source, Value::Null) || matches!(query, Value::Null) {
        return Ok(ScoringMode::Null);
    }
    if is_sparse_operand(source) && is_sparse_operand(query) {
        return Ok(ScoringMode::Sparse);
    }
    if as_multivector(source).is_some() && as_multivector(query).is_some() {
        return Ok(ScoringMode::MultiVector);
    }
    match (source, query) {
        (Value::Vector(_) | Value::List(_), Value::Vector(_) | Value::List(_)) => {
            Ok(ScoringMode::Vector)
        }
        (Value::Vector(_) | Value::List(_), Value::String(text)) => {
            Ok(ScoringMode::AutoEmbed(text.clone()))
        }
        (Value::String(_), Value::String(text)) => Ok(ScoringMode::Fts(text.clone())),
        (Value::String(_), Value::Vector(_) | Value::List(_)) => {
            Err("FTS source cannot be scored against a vector query".to_string())
        }
        _ => Err(format!(
            "unsupported source/query type combination: {:?} vs {:?}",
            std::mem::discriminant(source),
            std::mem::discriminant(query)
        )),
    }
}

/// A sparse vector, or the `{indices, values}` map a sparse parameter or
/// literal arrives as.
fn is_sparse_operand(v: &Value) -> bool {
    match v {
        Value::SparseVector { .. } => true,
        Value::Map(m) => m.len() == 2 && m.contains_key("indices") && m.contains_key("values"),
        _ => false,
    }
}

/// The sparse dot product of one row, as `similar_to` scores a sparse pair.
fn score_sparse_from_values(source: &Value, query: &Value) -> Result<f32, String> {
    match eval_sparse_similar_to_pure(source, query).map_err(|e| e.to_string())? {
        Value::Float(f) => Ok(f as f32),
        other => Err(format!("unexpected sparse score {other:?}")),
    }
}

/// MaxSim of one row: `query` and `source` are lists of vectors.
fn score_multivector_from_values(
    source: &Value,
    query: &Value,
    metric: &DistanceMetric,
) -> Result<f32, String> {
    let read = |v: &Value| match as_multivector(v) {
        Some(tokens) => tokens.map_err(|e| e.to_string()),
        None => Err("expected a list of vectors on both sides".to_string()),
    };
    maxsim(&read(query)?, &read(source)?, metric).map_err(|e| e.to_string())
}

/// Scores `source` against `query` row by row without leaving Arrow.
///
/// `None` unless both are `FixedSizeList<Float32>` of one width, which is what
/// two declared vector properties evaluate to; every other shape takes the
/// `Value` path. A row with a NULL on either side scores NULL. Each score is
/// [`score_vectors`] on the same numbers the `Value` path would hand it, so
/// the two paths return the same bits. With one source and no options there
/// is nothing to fuse, embed or look up.
fn score_fixed_size_lists(
    source: &ColumnarValue,
    query: &ColumnarValue,
    num_rows: usize,
    metric: impl Fn(usize) -> DFResult<DistanceMetric>,
) -> Option<DFResult<arrow_array::ArrayRef>> {
    let (source, query) = (F32Rows::try_new(source)?, F32Rows::try_new(query)?);
    if source.width() != query.width() {
        return None;
    }
    let mut builder = Float64Builder::with_capacity(num_rows);
    for row in 0..num_rows {
        match (source.row(row), query.row(row)) {
            (Some(a), Some(b)) => {
                let score = metric(row).and_then(|metric| {
                    score_vectors(a, b, &metric).map_err(|e| {
                        crate::typed_error::df_error_with(format!("similar_to vector: {e}"), e)
                    })
                });
                match score {
                    Ok(score) => builder.append_value(score as f64),
                    Err(e) => return Some(Err(e)),
                }
            }
            _ => builder.append_null(),
        }
    }
    Some(Ok(Arc::new(builder.finish())))
}

fn score_vectors_from_values(
    source: &Value,
    query: &Value,
    metric: &DistanceMetric,
) -> Result<f32, String> {
    let v1 = value_to_f32_vec(source).map_err(|e| e.to_string())?;
    let v2 = value_to_f32_vec(query).map_err(|e| e.to_string())?;
    score_vectors(&v1, &v2, metric).map_err(|e| e.to_string())
}

fn score_vectors_precomputed(
    source: &Value,
    query_vec: &[f32],
    metric: &DistanceMetric,
) -> Result<f32, String> {
    let v1 = value_to_f32_vec(source).map_err(|e| e.to_string())?;
    score_vectors(&v1, query_vec, metric).map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Which index a row is scored by
// ---------------------------------------------------------------------------

/// The labels of the node each source of a batch reads its property from.
struct RowLabels<'a> {
    /// Per source: the `{variable}._labels` column, when the batch has one.
    columns: Vec<Option<&'a dyn Array>>,
    sources: &'a [SourceProperty],
}

impl<'a> RowLabels<'a> {
    fn new(batch: &'a arrow_array::RecordBatch, sources: &'a [SourceProperty]) -> Self {
        let columns = sources
            .iter()
            .map(|source| {
                let var = source.variable.as_ref()?;
                batch
                    .column_by_name(&format!("{var}._labels"))
                    .map(|column| column.as_ref())
            })
            .collect();
        Self { columns, sources }
    }

    /// The labels of `source`'s node in `row`, the pattern's label first when
    /// the node has it. Without a column to read, the pattern's label is all
    /// that is known; `None` when there is none either.
    fn of(&self, source: usize, row: usize) -> DFResult<Option<Vec<String>>> {
        let planned = self.sources[source].label.as_ref();
        let Some(column) = self.columns[source].filter(|c| !c.is_null(row)) else {
            return Ok(planned.map(|label| vec![label.clone()]));
        };
        let mut labels = match arrow_to_value_at(column, row)? {
            Value::String(label) => vec![label],
            Value::List(items) => items
                .iter()
                .filter_map(|item| item.as_str().map(String::from))
                .collect(),
            _ => Vec::new(),
        };
        if let Some(at) = labels.iter().position(|label| Some(label) == planned) {
            labels[..=at].rotate_right(1);
        }
        Ok(Some(labels))
    }
}

/// The metric a source's vectors are compared by.
///
/// It is the metric of the vector index on the property, of the label the
/// row's node has, and cosine where there is no such index.
struct MetricRule {
    /// `(label, metric)` of every vector index on the property.
    declared: Vec<(String, DistanceMetric)>,
}

impl MetricRule {
    fn new(schema: &UniSchema, source: &SourceProperty) -> Self {
        let declared = schema
            .indexes
            .iter()
            .filter_map(|index| match index {
                IndexDefinition::Vector(config)
                    if Some(&config.property) == source.property.as_ref() =>
                {
                    Some((config.label.clone(), config.metric.clone()))
                }
                _ => None,
            })
            .collect();
        Self { declared }
    }

    /// The metric for a node with the labels `labels` reads.
    ///
    /// # Errors
    ///
    /// The labels fail to decode, or are not known and the property's indexes
    /// disagree.
    fn of_row(
        &self,
        labels: impl Fn() -> DFResult<Option<Vec<String>>>,
    ) -> DFResult<DistanceMetric> {
        // Cosine everywhere, indexed or not: no need to read the labels.
        if self
            .declared
            .iter()
            .all(|(_, m)| *m == DistanceMetric::Cosine)
        {
            return Ok(DistanceMetric::Cosine);
        }
        if let Some(labels) = labels()? {
            let declared = labels.iter().find_map(|label| {
                self.declared
                    .iter()
                    .find(|(declared, _)| declared == label)
                    .map(|(_, metric)| metric.clone())
            });
            return Ok(declared.unwrap_or(DistanceMetric::Cosine));
        }
        let (first, metric) = &self.declared[0];
        match self.declared.iter().find(|(_, m)| m != metric) {
            None => Ok(metric.clone()),
            Some((other, _)) => Err(datafusion::error::DataFusionError::Execution(format!(
                "similar_to: the vector indexes of '{first}' and '{other}' on this property \
                 use different metrics, and the node's label is not known here; give its \
                 variable a label in the pattern"
            ))),
        }
    }
}

/// The embedding model, with its query prefix, for text compared with `source`.
///
/// It is the model of the vector index on the property and one of `labels`.
/// Where the property or the labels are not known, it is the one model every
/// index that could be meant names.
fn embedding_model(
    schema: &UniSchema,
    source: &SourceProperty,
    labels: Option<Vec<String>>,
) -> DFResult<(String, Option<String>)> {
    let mut candidates: Vec<(&str, (String, Option<String>))> = Vec::new();
    for index in &schema.indexes {
        if let IndexDefinition::Vector(config) = index
            && let Some(embedding) = &config.embedding_config
            && source
                .property
                .as_ref()
                .is_none_or(|property| *property == config.property)
        {
            let model = (embedding.alias.clone(), embedding.query_prefix.clone());
            candidates.push((&config.label, model));
        }
    }
    if source.property.is_some()
        && let Some(labels) = &labels
    {
        let of_label = |label: &String| candidates.iter().find(|(l, _)| l == label);
        candidates = labels
            .iter()
            .find_map(of_label)
            .cloned()
            .into_iter()
            .collect();
    }
    let Some((_, model)) = candidates.first() else {
        let place = match (&source.property, labels.as_ref().and_then(|l| l.first())) {
            (Some(property), Some(label)) => format!(" for '{label}.{property}'"),
            _ => String::new(),
        };
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "similar_to: no vector index with embedding config found{place}. \
             Cannot auto-embed text query."
        )));
    };
    if candidates.iter().any(|(_, other)| other != model) {
        return Err(datafusion::error::DataFusionError::Execution(
            "similar_to: several vector indexes name an embedding model, and which one the \
             text is for is not known here; compare a node's own property, or pass a \
             vector instead of text"
                .to_string(),
        ));
    }
    Ok(model.clone())
}

/// The `(label, property)` of the full-text index that scores `source` for a
/// node with `labels`.
fn full_text_index(
    schema: &UniSchema,
    source: &SourceProperty,
    labels: Option<Vec<String>>,
) -> DFResult<(String, String)> {
    let Some(property) = &source.property else {
        return Err(datafusion::error::DataFusionError::Execution(
            "similar_to: text is scored by the full-text index of a node's property, and \
             the source is not one. Cannot compute text similarity without an appropriate \
             index."
                .to_string(),
        ));
    };
    let labels = labels.unwrap_or_default();
    let indexed = labels.iter().find(|label| {
        schema.indexes.iter().any(|index| {
            matches!(index, IndexDefinition::FullText(config)
                if config.label == **label && config.properties.contains(property))
        })
    });
    match indexed {
        Some(label) => Ok((label.clone(), property.clone())),
        None => Err(datafusion::error::DataFusionError::Execution(format!(
            "similar_to: no vector or full-text index found for property '{}.{property}'. \
             Cannot compute text similarity without an appropriate index.",
            labels.join(":")
        ))),
    }
}

// ---------------------------------------------------------------------------
// Async helpers (run on the process-wide runtime)
// ---------------------------------------------------------------------------

/// The vector of every request's text, in order: one call per model.
async fn embed_texts(
    graph_ctx: &GraphExecutionContext,
    requests: &[EmbedRequest],
) -> DFResult<Vec<Vec<f32>>> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    let runtime = graph_ctx.xervo_runtime().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "similar_to: cannot auto-embed text — Uni-Xervo runtime not configured. \
             Provide a pre-computed vector instead."
                .to_string(),
        )
    })?;
    let mut by_model: HashMap<&(String, Option<String>), Vec<usize>> = HashMap::new();
    for (at, request) in requests.iter().enumerate() {
        by_model.entry(&request.model).or_default().push(at);
    }
    let mut vectors = vec![Vec::new(); requests.len()];
    for ((alias, prefix), at) in by_model {
        let embedder = runtime.embedding(alias).await.map_err(|e| {
            crate::typed_error::df_error_with(format!("similar_to: failed to get embedder: {e}"), e)
        })?;
        let texts: Vec<String> = at
            .iter()
            .map(|&i| match prefix {
                Some(prefix) => format!("{prefix}{}", requests[i].text),
                None => requests[i].text.clone(),
            })
            .collect();
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let embedded = embedder.embed(&texts).await.map_err(|e| {
            crate::typed_error::df_error_with(format!("similar_to: embedding failed: {e}"), e)
        })?;
        if embedded.vectors.len() != at.len() {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "similar_to: embedding service returned {} vectors for {} texts",
                embedded.vectors.len(),
                at.len()
            )));
        }
        for (i, vector) in at.into_iter().zip(embedded.vectors) {
            vectors[i] = vector;
        }
    }
    Ok(vectors)
}

/// The normalized score of every document `search` matches.
///
/// All of them: the caller asks about rows it already has, wherever they rank.
async fn fts_search_batch(
    graph_ctx: &GraphExecutionContext,
    search: &SearchRequest,
    fts_k: f32,
) -> DFResult<HashMap<Vid, f32>> {
    let hits = graph_ctx
        .storage()
        .fts_search(
            &search.label,
            &search.property,
            &search.text,
            usize::MAX,
            None,
            Some(&graph_ctx.query_context()),
        )
        .await
        .map_err(|e| {
            crate::typed_error::df_error_with(format!("similar_to: FTS search failed: {e}"), e)
        })?;
    Ok(hits
        .into_iter()
        .map(|(vid, score)| (vid, normalize_bm25(score, fts_k)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read as NULL, an undecodable argument scored as "no value".
    #[test]
    fn an_undecodable_argument_is_an_error() {
        let bad = arrow_array::LargeBinaryArray::from(vec![b"\xff\xfe nothing".as_slice()]);
        let value = format!("{:?}", arrow_to_value_at(&bad, 0));
        assert!(value.starts_with("Err("), "read as {value}");
    }

    use arrow_array::types::Float32Type;
    use arrow_array::{ArrayRef, FixedSizeListArray, Float64Array};
    use datafusion::scalar::ScalarValue;

    const WIDTH: usize = 5;

    /// Rows of `WIDTH` components from a fixed sequence, with the cases the
    /// fast path must not get wrong: a NULL row, a zero vector, a NaN and an
    /// infinite component.
    fn rows(seed: u64, len: usize) -> Vec<Option<Vec<f32>>> {
        let mut state = seed;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) as f32 / (1u64 << 31) as f32) * 2.0 - 1.0
        };
        (0..len)
            .map(|i| match i % 11 {
                3 => None,
                5 => Some(vec![0.0; WIDTH]),
                7 => Some(vec![f32::NAN, next(), next(), next(), next()]),
                9 => Some(vec![f32::INFINITY, next(), next(), next(), next()]),
                _ => Some((0..WIDTH).map(|_| next()).collect()),
            })
            .collect()
    }

    fn column(rows: &[Option<Vec<f32>>]) -> ArrayRef {
        Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.iter().map(|r| {
                    r.as_ref()
                        .map(|v| v.iter().copied().map(Some).collect::<Vec<_>>())
                }),
                WIDTH as i32,
            ),
        )
    }

    fn scalar(row: Option<Vec<f32>>) -> ColumnarValue {
        let list = column(&[row]);
        ColumnarValue::Scalar(ScalarValue::FixedSizeList(Arc::new(
            list.as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap()
                .clone(),
        )))
    }

    /// What the `Value` path of `evaluate` returns for one row.
    fn by_value(
        source: &ColumnarValue,
        query: &ColumnarValue,
        metric: &DistanceMetric,
        row: usize,
    ) -> Option<f64> {
        let batch = arrow_array::RecordBatch::new_empty(Arc::new(Schema::empty()));
        let s = columnar_value_to_value(source, &batch, row).unwrap();
        let q = columnar_value_to_value(query, &batch, row).unwrap();
        if matches!(s, Value::Null) || matches!(q, Value::Null) {
            return None;
        }
        Some(score_vectors_from_values(&s, &q, metric).unwrap() as f64)
    }

    /// Asserts the fast path returns, bit for bit, what the `Value` path does.
    fn assert_same(source: &ColumnarValue, query: &ColumnarValue, len: usize, what: &str) {
        for metric in [
            DistanceMetric::Cosine,
            DistanceMetric::Dot,
            DistanceMetric::L2,
            DistanceMetric::L1,
        ] {
            let fast = score_fixed_size_lists(source, query, len, |_| Ok(metric.clone()))
                .expect("two FixedSizeList<Float32> values take the fast path")
                .unwrap();
            let fast = fast.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(fast.len(), len);
            for row in 0..len {
                let got = fast.is_valid(row).then(|| fast.value(row).to_bits());
                let want = by_value(source, query, &metric, row).map(f64::to_bits);
                assert_eq!(got, want, "{what}, {metric:?}, row {row}");
            }
        }
    }

    #[test]
    fn two_columns_score_as_the_value_path_does() {
        let (a, b) = (rows(1, 64), rows(2, 64));
        // Offset `b`'s special rows from `a`'s, so each meets an ordinary row.
        let b: Vec<_> = b.into_iter().cycle().skip(1).take(64).collect();
        assert_same(
            &ColumnarValue::Array(column(&a)),
            &ColumnarValue::Array(column(&b)),
            64,
            "array, array",
        );
    }

    #[test]
    fn a_sliced_column_scores_its_own_rows() {
        let (a, b) = (column(&rows(3, 64)), column(&rows(4, 64)));
        assert_same(
            &ColumnarValue::Array(a.slice(13, 40)),
            &ColumnarValue::Array(b.slice(7, 40)),
            40,
            "sliced arrays",
        );
    }

    #[test]
    fn a_scalar_on_either_side_scores_against_every_row() {
        let a = ColumnarValue::Array(column(&rows(5, 33)));
        for (what, one) in [
            ("a vector", Some(vec![0.25, -0.5, 1.0, 0.0, 2.0])),
            ("a zero vector", Some(vec![0.0; WIDTH])),
            ("NULL", None),
        ] {
            assert_same(
                &a,
                &scalar(one.clone()),
                33,
                &format!("array, scalar {what}"),
            );
            assert_same(&scalar(one), &a, 33, &format!("scalar {what}, array"));
        }
    }

    #[test]
    fn no_metric_means_cosine() {
        let a = ColumnarValue::Array(column(&rows(6, 16)));
        let b = ColumnarValue::Array(column(&rows(7, 16)));
        let source = SourceProperty {
            property: Some("emb".to_string()),
            ..SourceProperty::default()
        };
        let rule = MetricRule::new(&UniSchema::default(), &source);
        let score = |metric: &dyn Fn(usize) -> DFResult<DistanceMetric>| {
            score_fixed_size_lists(&a, &b, 16, metric).unwrap().unwrap()
        };
        let unset = score(&|_| rule.of_row(|| Ok(None)));
        let cosine = score(&|_| Ok(DistanceMetric::Cosine));
        assert_eq!(unset.to_data(), cosine.to_data());
    }

    #[test]
    fn other_shapes_keep_the_value_path() {
        let vectors = ColumnarValue::Array(column(&rows(8, 4)));
        // A literal or parameter query vector: a `List<Float64>` scalar.
        let list = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list(
            &vec![ScalarValue::Float64(Some(1.0)); WIDTH],
            &DataType::Float64,
            true,
        )));
        let cosine = |_| Ok(DistanceMetric::Cosine);
        assert!(score_fixed_size_lists(&vectors, &list, 4, cosine).is_none());
        // Another width: the `Value` path reports the mismatch.
        let narrow: ArrayRef = Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                vec![Some(vec![Some(1.0), Some(0.0)]); 4],
                2,
            ),
        );
        let narrow = ColumnarValue::Array(narrow);
        assert!(score_fixed_size_lists(&vectors, &narrow, 4, cosine).is_none());
    }
}
