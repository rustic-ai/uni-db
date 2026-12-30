// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Vector / FTS / hybrid search procedure bodies, relocated from
//! `procedure_call.rs` during the M4 vector/fts/search port.
//!
//! Each `run_*` function takes a [`QueryProcedureHost`] (the snapshot
//! wrapper) rather than a `&GraphExecutionContext`, so the
//! `procedures_plugin/{vector,fts,search}.rs` impls can call them from
//! `ProcedurePlugin::invoke` after downcasting `ctx.host`. The legacy
//! match arms in `procedure_call.rs::execute_procedure` are deleted
//! once the plugin registrations land.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    Float32Builder, Float64Builder, Int64Builder, StringBuilder, UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use datafusion::common::Result as DFResult;
use uni_common::Value;
use uni_common::core::id::Vid;
use uni_common::core::schema::{DataType, DistanceMetric};
use uni_common::options::{OptionError, OptionErrorKind, OptionMap};

use crate::query::df_graph::common::{arrow_err, calculate_score, exec_err};
use crate::query::df_graph::procedure_call::{
    create_empty_batch, extract_optional_filter, map_yield_to_canonical, positional_arg_error,
    require_string_arg,
};
use crate::query::df_graph::scan::{BlobEncoding, resolve_property_type};
use crate::query::executor::procedure_host::QueryProcedureHost;
use uni_query_functions::similar_to::normalize_bm25;

// Rust guideline compliant

// ---------------------------------------------------------------------------
// Argument helpers (kept here because vector/fts/search are the only callers)
// ---------------------------------------------------------------------------

pub(crate) fn extract_optional_threshold(args: &[Value], index: usize) -> Option<f64> {
    args.get(index)
        .and_then(|v| if v.is_null() { None } else { v.as_f64() })
}

/// Extract a required non-negative integer argument at a given position.
///
/// # Errors
///
/// [`positional_arg_error`] when the argument is missing, not an integer, or
/// negative.
pub(crate) fn require_int_arg(
    args: &[Value],
    index: usize,
    procedure: &str,
    name: &str,
) -> DFResult<usize> {
    let arg = args.get(index);
    arg.and_then(Value::as_u64)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| positional_arg_error(procedure, name, index, "a non-negative integer", arg))
}

/// Extract a vector from a `Value` (either `Value::Vector` or a list of
/// numbers).
pub(crate) fn extract_vector(val: &Value) -> DFResult<Vec<f32>> {
    match val {
        Value::Vector(vec) => Ok(vec.clone()),
        Value::List(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for v in arr {
                if let Some(f) = v.as_f64() {
                    out.push(f as f32);
                } else {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "Query vector must contain numbers".to_string(),
                    ));
                }
            }
            Ok(out)
        }
        _ => Err(datafusion::error::DataFusionError::Execution(
            "Query vector must be a list or vector".to_string(),
        )),
    }
}

/// Extract a multi-vector (a list of token vectors) from a `Value`, for
/// late-interaction (ColBERT / MaxSim) queries and document properties.
///
/// Accepts a `Value::List` whose elements are each a vector (`Value::Vector`
/// or a list of numbers, via [`extract_vector`]).
pub(crate) fn extract_vector_list(val: &Value) -> DFResult<Vec<Vec<f32>>> {
    match val {
        Value::List(arr) => arr.iter().map(extract_vector).collect(),
        _ => Err(datafusion::error::DataFusionError::Execution(
            "Multi-vector query must be a list of vectors".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Option maps (`uni_common::options::OptionMap`)
// ---------------------------------------------------------------------------

/// Turns an option refusal into the executor's error type.
///
/// The refusal travels as the error's source, which the API reports as
/// `UniError::InvalidArgument` (Python: `UniInvalidArgumentError`).
fn option_err(e: OptionError) -> datafusion::error::DataFusionError {
    crate::typed_error::df_error(e)
}

/// What an absent `options` argument reads as: an empty map.
static NO_OPTIONS: Value = Value::Null;

/// Declares the reranker keys for messages: one given without its trigger is
/// reported as belonging to it rather than as unknown.
fn declare_reranker_keys(map: OptionMap<'_>) -> OptionMap<'_> {
    map.with_other_mode_key("reranker_property", "the 'reranker' option")
        .with_other_mode_key("reranker_k", "the 'reranker' option")
        .with_other_mode_key(
            "reranker_query",
            "a cross-encoder 'reranker' (MaxSim scores against 'maxsim_query')",
        )
        .with_other_mode_key("maxsim_query", "reranker 'maxsim'")
        .with_other_mode_key("maxsim_metric", "reranker 'maxsim'")
}

/// Declares the ANN keys for messages (see [`declare_reranker_keys`]).
fn declare_ann_keys<'a>(map: OptionMap<'a>, applies_to: &str) -> OptionMap<'a> {
    ["nprobes", "refine_factor", "ef_search", "ef"]
        .into_iter()
        .fold(map, |m, key| m.with_other_mode_key(key, applies_to))
}

/// Reads a MaxSim metric name, case-insensitively.
///
/// # Errors
///
/// A name other than `cosine`, `dot`, `l2` or `euclidean`.
fn take_maxsim_metric(map: &mut OptionMap<'_>) -> Result<DistanceMetric, OptionError> {
    let Some(name) = map.take::<String>("maxsim_metric")? else {
        return Ok(DistanceMetric::Cosine);
    };
    match name.to_ascii_lowercase().as_str() {
        "cosine" => Ok(DistanceMetric::Cosine),
        "dot" => Ok(DistanceMetric::Dot),
        "l2" | "euclidean" => Ok(DistanceMetric::L2),
        _ => Err(map.invalid(
            "maxsim_metric",
            format!("must be one of 'cosine', 'dot', 'l2', 'euclidean', got '{name}'"),
        )),
    }
}

/// Reads the `over_fetch` factor (at least 1.0), or `default`.
///
/// # Errors
///
/// A non-number or a value below 1.0.
fn take_over_fetch(map: &mut OptionMap<'_>, default: f64) -> Result<f64, OptionError> {
    Ok(map
        .take_in::<f64, _>("over_fetch", 1.0..)?
        .unwrap_or(default))
}

/// Reads the `nprobes` / `refine_factor` / `ef_search` ANN tuning knobs
/// (absent = Lance default). `ef` is an alias of `ef_search`, the HNSW
/// search-time beam width; giving both is refused.
///
/// # Errors
///
/// A value that is not an integer of at least 1, or both `ef` and `ef_search`.
fn take_vector_query_opts(
    map: &mut OptionMap<'_>,
) -> Result<uni_store::VectorQueryOpts, OptionError> {
    let nprobes = map.take_in::<usize, _>("nprobes", 1..)?;
    let refine_factor = map.take_in::<u32, _>("refine_factor", 1..)?;
    let ef_search = map.take_in::<usize, _>("ef_search", 1..)?;
    let ef_alias = map.take_in::<usize, _>("ef", 1..)?;
    if ef_search.is_some() && ef_alias.is_some() {
        return Err(map.invalid(
            "ef",
            "is an alias of 'ef_search'; give one of them, not both",
        ));
    }
    Ok(uni_store::VectorQueryOpts {
        nprobes,
        refine_factor,
        ef: ef_search.or(ef_alias),
    })
}

/// Detects whether a property is a multi-vector (`List<FixedSizeList<Float32>>`)
/// column, given the label's property metadata.
fn is_multivector_property(
    property: &str,
    label_props: Option<&HashMap<String, uni_common::core::schema::PropertyMeta>>,
) -> bool {
    matches!(
        resolve_property_type(property, label_props),
        arrow_schema::DataType::List(ref inner)
            if matches!(inner.data_type(), arrow_schema::DataType::FixedSizeList(_, _))
    )
}

/// Whether a property declared as `declared` can hold a list of token vectors:
/// a multi-vector, a list of lists of numbers, or a type that holds any value.
fn can_hold_token_vectors(declared: &DataType) -> bool {
    let is_vector = |item: &DataType| match item {
        DataType::Vector { .. } | DataType::CypherValue => true,
        DataType::List(number) => matches!(
            **number,
            DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::CypherValue
        ),
        _ => false,
    };
    match declared {
        DataType::CypherValue => true,
        DataType::List(item) => is_vector(item),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Reranker configuration + per-call reranker context
// ---------------------------------------------------------------------------

/// Sentinel reranker alias selecting in-process MaxSim (late-interaction /
/// ColBERT) scoring instead of a neural cross-encoder model.
pub(super) const MAXSIM_RERANKER: &str = "maxsim";

/// Configuration for an optional reranking stage.
///
/// When `alias` equals [`MAXSIM_RERANKER`], scoring is in-process MaxSim over a
/// stored multi-vector property (`maxsim_query` is the per-token query and
/// `metric` its similarity metric); otherwise it is a neural cross-encoder.
pub(super) struct RerankerConfig {
    pub alias: String,
    pub property: String,
    pub k: usize,
    pub query_override: Option<String>,
    /// MaxSim query multi-vector; `Some` only for the [`MAXSIM_RERANKER`] alias.
    pub maxsim_query: Option<Vec<Vec<f32>>>,
    /// Similarity metric for MaxSim scoring (default `Cosine`).
    pub metric: DistanceMetric,
}

/// Reads the reranker options; `None` without a `reranker` key.
///
/// `reranker_k` must lie in `k..=max(k, 1000)` (default `3k`, capped there).
/// Under `reranker: 'maxsim'`, `maxsim_query` is required and `maxsim_metric`
/// read; otherwise (a cross-encoder) `reranker_query` is read. A key of the
/// mode not chosen stays unread, so `finish()` refuses it.
///
/// # Errors
///
/// A mistyped value, a `reranker_k` outside its range, a missing
/// `maxsim_query`, an unknown `maxsim_metric`, or a missing `reranker_property`
/// (always required under `'maxsim'`; with a cross-encoder it defaults to
/// `default_text_property` when there is one).
pub(super) fn parse_reranker_options(
    map: &mut OptionMap<'_>,
    k: usize,
    default_text_property: Option<&str>,
) -> Result<Option<RerankerConfig>, OptionError> {
    let Some(alias) = map.take::<String>("reranker")? else {
        return Ok(None);
    };
    // MaxSim reranks a multi-vector property; the text property a cross-encoder
    // reads by default is never one, so under 'maxsim' it must be named.
    let property = match map.take::<String>("reranker_property")? {
        Some(p) => p,
        None if alias == MAXSIM_RERANKER => {
            return Err(map.invalid(
                "reranker_property",
                "is required with reranker 'maxsim': name the multi-vector \
                 (LIST<VECTOR>) property to score against 'maxsim_query'",
            ));
        }
        None => match default_text_property {
            Some(p) => p.to_owned(),
            None => {
                return Err(map.invalid(
                    "reranker_property",
                    "is required with a cross-encoder reranker here: name the text \
                     property whose value is scored against the query",
                ));
            }
        },
    };
    // Rerank at least `k` candidates and at most `max(k, 1000)`.
    let upper = k.max(1000);
    let reranker_k = map
        .take_in::<usize, _>("reranker_k", k..=upper)?
        .unwrap_or_else(|| k.saturating_mul(3).min(upper));
    let (query_override, maxsim_query, metric) = if alias == MAXSIM_RERANKER {
        let query = map.require::<Vec<Vec<f32>>>("maxsim_query")?;
        if query.is_empty() {
            return Err(map.invalid("maxsim_query", "must hold at least one token vector"));
        }
        (None, Some(query), take_maxsim_metric(map)?)
    } else {
        (
            map.take::<String>("reranker_query")?,
            None,
            DistanceMetric::Cosine,
        )
    };
    Ok(Some(RerankerConfig {
        alias,
        property,
        k: reranker_k,
        query_override,
        maxsim_query,
        metric,
    }))
}

/// Refuses a cross-encoder rerank with no query text to score against.
///
/// MaxSim scores against `maxsim_query` and is exempt.
fn check_rerank_inputs(context: &str, rcfg: &RerankerConfig, has_query_text: bool) -> DFResult<()> {
    if rcfg.alias != MAXSIM_RERANKER && !has_query_text && rcfg.query_override.is_none() {
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "Cannot rerank: query is a pre-computed vector. \
             Provide reranker_query in options ({context})."
        )));
    }
    Ok(())
}

/// Refuses a MaxSim rerank of a property that can never hold token vectors.
///
/// Such a one is undeclared (a list of lists is refused there) or declared with
/// another type ([`can_hold_token_vectors`]). It has no token vectors, so every row scored 0 and a misspelled name
/// gave the rows in no useful order.
fn check_maxsim_property(
    host: &QueryProcedureHost,
    context: &str,
    label: &str,
    rcfg: &RerankerConfig,
) -> DFResult<()> {
    if rcfg.alias != MAXSIM_RERANKER {
        return Ok(());
    }
    let schema = host.storage().schema_manager().schema();
    let declared = schema.label_properties(label);
    let is = match declared.and_then(|properties| properties.get(&rcfg.property)) {
        Some(meta) if can_hold_token_vectors(&meta.r#type) => return Ok(()),
        Some(meta) => format!("is {}", meta.r#type.repr_name()),
        None => "is not declared".to_owned(),
    };
    Err(option_err(OptionError::new(
        context,
        Some("reranker_property"),
        OptionErrorKind::Invalid,
        format!(
            "'reranker_property' must name a multi-vector (LIST<VECTOR(N)>) property for \
             reranker 'maxsim', and {label}.{} {is}",
            rcfg.property
        ),
    )))
}

fn sigmoid(x: f32) -> f32 {
    1.0 / (1.0 + (-x).exp())
}

/// Context from a cross-encoder reranking stage.
pub(super) struct RerankContext {
    pub scores: HashMap<Vid, f32>,
    pub props: HashMap<Vid, uni_common::Properties>,
}

/// Run the optional cross-encoder rerank stage over retrieval results.
///
/// With no `reranker_config` the results pass through untouched. Otherwise the
/// reranker query is `query_override` when set, else `fallback_query`.
async fn apply_rerank(
    host: &QueryProcedureHost,
    results: Vec<(Vid, f32)>,
    label: &str,
    reranker_config: Option<&RerankerConfig>,
    fallback_query: &str,
    k: usize,
) -> DFResult<(Vec<(Vid, f32)>, Option<RerankContext>)> {
    let Some(rcfg) = reranker_config else {
        return Ok((results, None));
    };
    let reranker_query = rcfg.query_override.as_deref().unwrap_or(fallback_query);
    let (reranked, ctx) = rerank_candidates(host, results, label, reranker_query, rcfg, k).await?;
    Ok((reranked, Some(ctx)))
}

async fn rerank_candidates(
    host: &QueryProcedureHost,
    candidates: Vec<(Vid, f32)>,
    label: &str,
    query_text: &str,
    config: &RerankerConfig,
    k: usize,
) -> DFResult<(Vec<(Vid, f32)>, RerankContext)> {
    let vids: Vec<Vid> = candidates.iter().map(|(v, _)| *v).collect();

    let property_manager = host.property_manager().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot rerank: property manager not available on host".to_string(),
        )
    })?;
    let query_ctx = host.query_context();
    let props_map = property_manager
        .get_batch_vertex_props_for_label(&vids, label, Some(&query_ctx))
        .await
        .map_err(exec_err)?;

    // MaxSim (late-interaction / ColBERT) rerank: no neural model — score each
    // candidate's stored multi-vector property against the query multi-vector
    // in-process. Pure CPU; `reranker_k` (clamped <= 1000) bounds the work.
    if config.alias == MAXSIM_RERANKER {
        let query = config.maxsim_query.as_ref().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "maxsim reranker requires a valid 'maxsim_query' option (a list of vectors)"
                    .to_string(),
            )
        })?;
        let mut scored: Vec<(Vid, f32)> = Vec::with_capacity(vids.len());
        for vid in &vids {
            // Missing/empty multi-vector property -> no document tokens -> score 0.
            let doc_tokens = props_map
                .get(vid)
                .and_then(|p| p.get(&config.property))
                .map(extract_vector_list)
                .transpose()?
                .unwrap_or_default();
            let score = uni_query_functions::similar_to::maxsim(query, &doc_tokens, &config.metric)
                .map_err(exec_err)?;
            scored.push((*vid, score));
        }
        let rerank_map: HashMap<Vid, f32> = scored.iter().copied().collect();
        let mut reranked = scored;
        reranked.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                // Deterministic tie-break by ascending vid, matching the DAAT storage path
                // (`HeapEntry`), so top-k *membership* at a score tie is stable rather than
                // dependent on HashSet/HashMap candidate iteration order (issue #95).
                .then_with(|| a.0.as_u64().cmp(&b.0.as_u64()))
        });
        reranked.truncate(k);
        return Ok((
            reranked,
            RerankContext {
                scores: rerank_map,
                props: props_map,
            },
        ));
    }

    let doc_texts: Vec<String> = vids
        .iter()
        .map(|vid| {
            props_map
                .get(vid)
                .and_then(|p| p.get(&config.property))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        })
        .collect();

    let runtime = host.xervo_runtime().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot rerank: Uni-Xervo runtime not configured".to_string(),
        )
    })?;
    let reranker = runtime.reranker(&config.alias).await.map_err(exec_err)?;
    let doc_refs: Vec<&str> = doc_texts.iter().map(|s| s.as_str()).collect();
    let scored = reranker.rerank(query_text, &doc_refs).await.map_err(|e| {
        crate::typed_error::df_error_with(format!("Reranker inference failed: {e}"), e)
    })?;

    let mut reranked: Vec<(Vid, f32)> = scored
        .iter()
        .map(|sd| (vids[sd.index], sigmoid(sd.score)))
        .collect();
    reranked.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            // Deterministic tie-break by ascending vid, matching the DAAT storage path
            // (`HeapEntry`), so top-k *membership* at a score tie is stable rather than
            // dependent on HashSet/HashMap candidate iteration order (issue #95).
            .then_with(|| a.0.as_u64().cmp(&b.0.as_u64()))
    });
    reranked.truncate(k);

    let rerank_map: HashMap<Vid, f32> = scored
        .iter()
        .map(|sd| (vids[sd.index], sigmoid(sd.score)))
        .collect();

    Ok((
        reranked,
        RerankContext {
            scores: rerank_map,
            props: props_map,
        },
    ))
}

/// How many flushed search hits the label's unflushed rows can displace: the
/// distinct vids that are live in L0, tombstoned there, or fail the filter.
fn shadow_count(
    l0_live: &[Vid],
    tombstoned: &std::collections::HashSet<Vid>,
    excluded: &std::collections::HashSet<Vid>,
) -> usize {
    let mut vids: std::collections::HashSet<Vid> = l0_live.iter().copied().collect();
    vids.extend(tombstoned.iter().copied());
    vids.extend(excluded.iter().copied());
    vids.len()
}

/// Default Lance candidate over-fetch multiplier for native multi-vector
/// (ColBERT / MaxSim) first-stage retrieval. Lance ANN over the flushed set is
/// only a *candidate generator*; the exact MaxSim re-rank picks the true top-k,
/// so we pull a few times `k` to preserve recall.
pub(crate) const MULTIVECTOR_OVER_FETCH: usize = 4;

/// First-stage native multi-vector (ColBERT / MaxSim) retrieval **with L0
/// visibility**.
///
/// Single-vector search merges unflushed L0 rows into Lance's ranking directly,
/// because the in-process distance is on the identical scale as Lance's
/// `_distance`. Multi-vector cannot: Lance's `_distance` is an opaque internal
/// aggregate whose scale cannot be matched against an in-process MaxSim. So this
/// treats Lance as a pure **candidate generator** over flushed/indexed data,
/// unions its hits with the live L0 vids for the label (minus tombstones), and
/// re-scores *every* candidate in-process with exact MaxSim. Flushed and
/// unflushed rows therefore share one consistent, exact ranking, and a query
/// sees recent writes without an explicit `flush()`.
///
/// Returns the top-`k` `(vid, maxsim_similarity)` (higher = better) plus the
/// fetched property map, which the caller reuses to materialise node columns
/// without a second fetch. `retrieval_k` is the Lance over-fetch count.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn multivector_rerank(
    storage: &uni_store::storage::StorageManager,
    property_manager: &uni_store::PropertyManager,
    query_ctx: &uni_store::QueryContext,
    label: &str,
    property: &str,
    query: &[Vec<f32>],
    k: usize,
    retrieval_k: usize,
    filter: Option<&str>,
    opts: uni_store::VectorQueryOpts,
    metric: &DistanceMetric,
) -> DFResult<(Vec<(Vid, f32)>, HashMap<Vid, uni_common::Properties>)> {
    // 1. Live L0 candidates (and tombstones) for the label, and the unflushed
    //    rows whose current values fail `filter`. The filter in step 2 reaches
    //    flushed rows only; these are dropped from both sides of the union: the
    //    L0 side so an excluded row cannot take a top-k slot, and the Lance
    //    side so a flushed row that an unflushed update moved out of the filter
    //    stops matching (#343).
    let (l0_live, tombstoned) = uni_store::collect_l0_label_candidates(query_ctx, label);
    let excluded = storage
        .l0_rows_failing_filter(label, filter, query_ctx)
        .await
        .map_err(exec_err)?;

    //    Each unflushed vid can displace at most one flushed hit — dropped as
    //    tombstoned or filtered out, or re-scored lower against its new
    //    tokens. Fetching that many more keeps `retrieval_k` unaffected flushed
    //    candidates; a fixed over-fetch returned too few rows, or none, when
    //    the best matches had unflushed changes.
    let fetch_k = retrieval_k.saturating_add(shadow_count(&l0_live, &tombstoned, &excluded));

    // 2. Candidate generation over flushed/indexed data.
    //
    //    MUVERA fast path (main line only): if the property has a MUVERA index, encode
    //    the query into a Fixed-Dimensional Encoding and run the single-vector ANN over
    //    the derived `__fde_*` column (Dot metric). This replaces the heavier native
    //    multi-vector ANN with a fast single-vector ANN; the exact MaxSim re-rank below
    //    is unchanged. On forks we keep the native brute-force branch scan (the FDE index
    //    isn't branched), and `multivector_search` also handles L0-only corpora.
    let lance_hits = {
        let muvera_hits = if storage.fork_scope().is_none() {
            let schema = storage.schema_manager().schema();
            schema
                .online_vector_index(label, property)
                .and_then(|cfg| uni_store::storage::muvera_index::fde_spec_for_config(&schema, cfg))
        } else {
            None
        };
        match muvera_hits {
            Some(spec) => {
                let encoder =
                    uni_common::muvera::FdeEncoder::new(&spec.params).map_err(exec_err)?;
                let fde_q = encoder.encode_query(query).map_err(exec_err)?;
                storage
                    .muvera_fde_candidates(
                        label,
                        &spec.derived_col,
                        &fde_q,
                        fetch_k,
                        filter,
                        opts,
                        Some(query_ctx),
                    )
                    .await
                    .map_err(exec_err)?
            }
            None => storage
                .multivector_search(
                    label,
                    property,
                    query,
                    fetch_k,
                    filter,
                    opts,
                    Some(query_ctx),
                )
                .await
                .map_err(exec_err)?,
        }
    };

    // 3. Union(Lance, L0) minus tombstoned and filtered-out, deduped. The hits
    //    that are live in L0 are left to the second loop.
    let mut seen: std::collections::HashSet<Vid> = std::collections::HashSet::new();
    let mut candidates: Vec<Vid> = Vec::new();
    let buffered: std::collections::HashSet<Vid> = l0_live.iter().copied().collect();
    for (vid, _) in &lance_hits {
        if !buffered.contains(vid)
            && !tombstoned.contains(vid)
            && !excluded.contains(vid)
            && seen.insert(*vid)
        {
            candidates.push(*vid);
        }
    }
    // Every hit is scored, however many the caller asked for: `retrieval_k` is
    // the caller's `k` times its `over_fetch`, and a fixed cap here returned
    // fewer than `k` rows.
    for vid in l0_live {
        if !tombstoned.contains(&vid) && !excluded.contains(&vid) && seen.insert(vid) {
            candidates.push(vid);
        }
    }

    // 4. Fetch token properties for all candidates (L0 + Lance merged, tombstone
    //    aware).
    let mut props_map = property_manager
        .get_batch_vertex_props_for_label(&candidates, label, Some(query_ctx))
        .await
        .map_err(exec_err)?;
    // A vertex an unflushed relabel put under the label has no L0 property row
    // and no flushed row under this label; it is scored by its flushed
    // properties.
    for (vid, props) in storage
        .l0_label_joined_props(label, query_ctx)
        .await
        .map_err(exec_err)?
    {
        if seen.contains(&vid) {
            props_map.insert(vid, props);
        }
    }

    // 5. Exact in-process MaxSim re-score. A vid absent from `props_map` is not
    //    visible (filtered by tombstone / version) and is dropped; a vid present
    //    but missing the property has no document tokens and scores 0 (matching
    //    the cross-encoder MaxSim rerank path). A dimension mismatch propagates
    //    as a hard error.
    let mut scored: Vec<(Vid, f32)> = Vec::with_capacity(candidates.len());
    for vid in &candidates {
        let Some(props) = props_map.get(vid) else {
            continue;
        };
        let doc_tokens = match props.get(property) {
            Some(v) => extract_vector_list(v)?,
            None => Vec::new(),
        };
        let score = uni_query_functions::similar_to::maxsim(query, &doc_tokens, metric)
            .map_err(exec_err)?;
        scored.push((*vid, score));
    }

    // 6. Top-k by similarity (higher = better).
    scored.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            // Deterministic tie-break by ascending vid, matching the DAAT storage path
            // (`HeapEntry`), so top-k *membership* at a score tie is stable rather than
            // dependent on HashSet/HashMap candidate iteration order (issue #95).
            .then_with(|| a.0.as_u64().cmp(&b.0.as_u64()))
    });
    scored.truncate(k);

    Ok((scored, props_map))
}

/// Scored sparse-vector retrieval with exact dot-product re-scoring and L0
/// union — the sparse analogue of [`multivector_rerank`]. The sparse index is a
/// flushed-only candidate generator; this helper unions live L0 rows, fetches
/// properties MVCC/tombstone-aware, and re-scores *every* candidate exactly via
/// `sparse_dot`, so a query sees recent writes (and never a tombstoned/stale
/// row) without an explicit `flush()`.
///
/// Returns the top-`k` `(vid, dot_score)` (higher = better) plus the fetched
/// property map for node materialisation. `retrieval_k` is the index over-fetch.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn sparse_rerank(
    storage: &uni_store::storage::StorageManager,
    property_manager: &uni_store::PropertyManager,
    query_ctx: &uni_store::QueryContext,
    label: &str,
    property: &str,
    query: &uni_sparse_vector::SparseVector,
    k: usize,
    retrieval_k: usize,
    filter: Option<&str>,
) -> DFResult<(Vec<(Vid, f32)>, HashMap<Vid, uni_common::Properties>)> {
    // 1. Live L0 candidates (and tombstones) for the label, and the unflushed
    //    rows whose current values fail `filter`. The filter in step 2 reaches
    //    flushed rows only; these are dropped from both sides of the union: the
    //    L0 side so an excluded row cannot take a top-k slot, and the flushed
    //    side so a row that an unflushed update moved out of the filter stops
    //    matching (#344).
    let (l0_live, tombstoned) = uni_store::collect_l0_label_candidates(query_ctx, label);
    let excluded = storage
        .l0_rows_failing_filter(label, filter, query_ctx)
        .await
        .map_err(exec_err)?;
    //    See `multivector_rerank`: each unflushed vid can displace at most one
    //    flushed hit, so that many more are fetched.
    let fetch_k = retrieval_k.saturating_add(shadow_count(&l0_live, &tombstoned, &excluded));

    // 2. Flushed candidate generation via the sparse index (term-matching vids),
    //    scoped to the flushed rows `filter` allows.
    //
    // The IDF modifier, when the index asks for it, rescales the query's
    // weights once here (#120). Both the index scan below and the exact
    // `sparse_dot` re-score in step 5 then consume the *same* reweighted query,
    // which is the only way the two stay consistent — scaling inside the index
    // alone would be undone by the re-score.
    let raw_pairs: Vec<(u32, f32)> = query.iter().collect();
    let query_pairs = storage
        .sparse_idf_scaled_query(label, property, &raw_pairs)
        .await
        .map_err(exec_err)?;
    let scaled_query = if query_pairs == raw_pairs {
        None
    } else {
        let (indices, values): (Vec<u32>, Vec<f32>) = query_pairs.iter().copied().unzip();
        Some(uni_sparse_vector::SparseVector::new(indices, values).map_err(exec_err)?)
    };
    let scoring_query = scaled_query.as_ref().unwrap_or(query);

    let flushed = storage
        .sparse_search(
            label,
            property,
            &query_pairs,
            fetch_k,
            filter,
            Some(query_ctx),
        )
        .await
        .map_err(exec_err)?;

    // 3. Union(flushed, L0) minus tombstoned and filtered-out, deduped.
    let mut seen: std::collections::HashSet<Vid> = std::collections::HashSet::new();
    let mut candidates: Vec<Vid> = Vec::new();
    for (vid, _) in &flushed {
        if !tombstoned.contains(vid) && !excluded.contains(vid) && seen.insert(*vid) {
            candidates.push(*vid);
        }
    }
    for vid in l0_live {
        if !tombstoned.contains(&vid) && !excluded.contains(&vid) && seen.insert(vid) {
            candidates.push(vid);
        }
    }

    // 4. Fetch properties for all candidates (MVCC/tombstone aware: a vid that
    //    is not visible under this snapshot is absent from `props_map`).
    let mut props_map = property_manager
        .get_batch_vertex_props_for_label(&candidates, label, Some(query_ctx))
        .await
        .map_err(exec_err)?;
    // A vertex an unflushed relabel put under the label has no L0 property row
    // and no flushed row under this label; it is scored by its flushed
    // properties.
    for (vid, props) in storage
        .l0_label_joined_props(label, query_ctx)
        .await
        .map_err(exec_err)?
    {
        if seen.contains(&vid) {
            props_map.insert(vid, props);
        }
    }

    // 5. Exact dot re-score. Absent vid → not visible → dropped. Present but
    //    missing the property → no document terms → score 0. The fetched
    //    property is the latest (L0-merged) value, so an L0 update re-scores
    //    against the new weights even though the stale flushed posting matched.
    let mut scored: Vec<(Vid, f32)> = Vec::with_capacity(candidates.len());
    for vid in &candidates {
        let Some(props) = props_map.get(vid) else {
            continue;
        };
        // The native value or the `{indices, values}` map form a sparse vector
        // can be stored as; `from_pairs` canonicalizes the latter.
        let score = match props.get(property).and_then(Value::sparse_parts) {
            Some((indices, values)) => {
                match uni_sparse_vector::SparseVector::from_pairs(
                    indices.into_iter().zip(values).collect(),
                ) {
                    Ok(doc) => uni_sparse_vector::ops::sparse_dot(scoring_query, &doc),
                    Err(_) => 0.0,
                }
            }
            None => 0.0,
        };
        // A zero score means no query-term overlap — not a sparse match. Dropping
        // it keeps the L0 brute-force path and the flushed-index path (which only
        // surfaces term-overlapping docs via its `term_id IN (...)` filter)
        // returning the same set, instead of the L0 path padding top-k with
        // irrelevant zero-overlap docs.
        if score > 0.0 {
            scored.push((*vid, score));
        }
    }

    // 6. Top-k by similarity (higher = better).
    scored.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            // Deterministic tie-break by ascending vid, matching the DAAT storage path
            // (`HeapEntry`), so top-k *membership* at a score tie is stable rather than
            // dependent on HashSet/HashMap candidate iteration order (issue #95).
            .then_with(|| a.0.as_u64().cmp(&b.0.as_u64()))
    });
    scored.truncate(k);
    Ok((scored, props_map))
}

/// Parse the `query` argument of `uni.sparse.query` into a [`SparseVector`].
/// Accepts a `Value::SparseVector` (the typical query-parameter form) or a map
/// `{indices: [...], values: [...]}`.
fn extract_sparse_query(
    context: &str,
    key: &str,
    val: &Value,
) -> Result<uni_sparse_vector::SparseVector, OptionError> {
    let invalid =
        |detail: String| OptionError::new(context, Some(key), OptionErrorKind::Invalid, detail);
    match val {
        Value::SparseVector { indices, values } => {
            uni_sparse_vector::SparseVector::new(indices.clone(), values.clone())
                .map_err(|e| invalid(format!("'{key}' is not a valid sparse vector: {e}")))
        }
        Value::Map(_) => {
            // `{indices, values}`: strict, so a negative index or a stray key
            // is refused instead of wrapping or being dropped.
            let none = HashMap::new();
            let parent = OptionMap::from_map(context, &none);
            let mut map = parent.sub_map(key, std::borrow::Cow::Borrowed(val))?;
            let indices = map.require::<Vec<u32>>("indices")?;
            let values = map.require::<Vec<f32>>("values")?;
            map.finish()?;
            if indices.len() != values.len() {
                return Err(invalid(format!(
                    "'{key}' has {} indices and {} values; they must pair up",
                    indices.len(),
                    values.len()
                )));
            }
            uni_sparse_vector::SparseVector::from_pairs(indices.into_iter().zip(values).collect())
                .map_err(|e| invalid(format!("'{key}' is not a valid sparse vector: {e}")))
        }
        other => Err(invalid(format!(
            "'{key}' must be a sparse vector or an {{indices, values}} map, got {}",
            other.type_name()
        ))),
    }
}

/// `uni.sparse.query(label, property, query, k, filter?, threshold?, options?)`.
pub(crate) async fn run_sparse_query(
    host: &QueryProcedureHost,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    const CONTEXT: &str = "uni.sparse.query";
    let label = require_string_arg(args, 0, "uni.sparse.query", "label")?;
    let property = require_string_arg(args, 1, "uni.sparse.query", "property")?;
    let query_val = args.get(2).ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "uni.sparse.query: third argument (query) is required".to_string(),
        )
    })?;
    let k = require_int_arg(args, 3, "uni.sparse.query", "k")?;
    let filter = extract_optional_filter(args, 4);
    let threshold = extract_optional_threshold(args, 5);

    // Options first: a refused option fails before any embedding or I/O.
    let mut options = declare_reranker_keys(
        OptionMap::from_value(CONTEXT, args.get(6).unwrap_or(&NO_OPTIONS)).map_err(option_err)?,
    );
    let over_fetch =
        take_over_fetch(&mut options, MULTIVECTOR_OVER_FETCH as f64).map_err(option_err)?;
    let reranker_config = parse_reranker_options(&mut options, k, None).map_err(option_err)?;
    options.finish().map_err(option_err)?;

    // A string query is auto-embedded via the sparse index's configured model;
    // otherwise it's an explicit sparse vector / {indices,values} map.
    let query_text = query_val.as_str().map(String::from);
    if let Some(rcfg) = reranker_config.as_ref() {
        check_maxsim_property(host, CONTEXT, &label, rcfg)?;
        check_rerank_inputs(CONTEXT, rcfg, query_text.is_some())?;
    }
    let query = match query_text.as_deref() {
        Some(text) => auto_embed_sparse_text(host, &label, &property, text).await?,
        None => extract_sparse_query(CONTEXT, "query", query_val).map_err(option_err)?,
    };
    // With a reranker, the sparse stage keeps `reranker_k` candidates for it.
    let first_k = reranker_config.as_ref().map_or(k, |rc| rc.k);
    let retrieval_k = (((first_k as f64) * over_fetch).ceil() as usize).max(first_k);

    let storage = host.storage();
    let query_ctx = host.query_context();
    let property_manager = host.property_manager().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot run sparse query: property manager not available on host".to_string(),
        )
    })?;

    let (mut results, props) = sparse_rerank(
        storage,
        property_manager,
        &query_ctx,
        &label,
        &property,
        &query,
        first_k,
        retrieval_k,
        filter.as_deref(),
    )
    .await?;

    if let Some(min_score) = threshold {
        results.retain(|(_, s)| *s >= min_score as f32);
    }
    if results.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    // Without a reranker, emit the exact dot score as `score` and reuse the
    // fetched props for node materialisation by routing through the rerank
    // context (bypasses `calculate_score`). The metric is cosmetic here.
    let metric = DistanceMetric::Cosine;
    let rerank_ctx = match reranker_config.as_ref() {
        Some(rcfg) => {
            let rerank_query = rcfg
                .query_override
                .as_deref()
                .or(query_text.as_deref())
                .unwrap_or("");
            let (reranked, ctx) =
                rerank_candidates(host, results, &label, rerank_query, rcfg, k).await?;
            results = reranked;
            ctx
        }
        None => RerankContext {
            scores: results.iter().copied().collect(),
            props,
        },
    };
    let batch_ctx = BatchBuildCtx {
        yield_items,
        target_properties,
        host,
        schema,
        rerank_ctx: Some(&rerank_ctx),
    };
    build_search_result_batch(
        &results,
        &label,
        RetrievalScore::Distance(&metric),
        &batch_ctx,
    )
    .await
}

// ---------------------------------------------------------------------------
// Auto-embed
// ---------------------------------------------------------------------------

async fn auto_embed_text(
    host: &QueryProcedureHost,
    label: &str,
    property: &str,
    query_text: &str,
) -> DFResult<Vec<f32>> {
    let storage = host.storage();
    let uni_schema = storage.schema_manager().schema();
    let index_config = uni_schema.declared_vector_index(label, property);

    let embedding_config = index_config
        .and_then(|cfg| cfg.embedding_config.as_ref())
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "Cannot auto-embed: vector index for {label}.{property} has no embedding_config. \
                 Either provide a pre-computed vector or create the index with embedding options."
            ))
        })?;

    let runtime = host.xervo_runtime().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot auto-embed: Uni-Xervo runtime not configured".to_string(),
        )
    })?;

    let prefixed_query = match &embedding_config.query_prefix {
        Some(prefix) => format!("{prefix}{query_text}"),
        None => query_text.to_string(),
    };

    let embeddings = match runtime.embedding(&embedding_config.alias).await {
        Ok(embedder) => {
            embedder
                .embed(&[prefixed_query.as_str()])
                .await
                .map_err(exec_err)?
                .vectors
        }
        Err(per_task_err) => hybrid_head_for_query(
            host,
            &embedding_config.alias,
            &prefixed_query,
            uni_xervo::traits::HeadSet::DENSE,
        )
        .await
        .and_then(|r| r.dense)
        .ok_or_else(|| exec_err(per_task_err))?,
    };
    embeddings.into_iter().next().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Embedding service returned no results".to_string(),
        )
    })
}

/// Embed a query string through a hybrid model's single forward pass, taking
/// one head (#122).
///
/// A hybrid alias resolves only through `hybrid_embedder`: `runtime.embedding`
/// and `runtime.multi_vector_embedder` are per-task resolvers and report a
/// capability mismatch for it. So a column whose `embedding_config` names a
/// hybrid model — which is the ordinary setup for BGE-M3-style single-pass
/// auto-embed, where one alias fills both a `Vector` and a `List<Vector>`
/// column — could not answer a text query on either head.
///
/// Returns `None` when the alias is not hybrid, so the caller can surface the
/// per-task resolver's own error rather than this one.
async fn hybrid_head_for_query(
    host: &QueryProcedureHost,
    alias: &str,
    text: &str,
    head: uni_xervo::traits::HeadSet,
) -> Option<uni_xervo::traits::HybridEmbedResult> {
    let runtime = host.xervo_runtime()?;
    let embedder = runtime.hybrid_embedder(alias).await.ok()?;
    embedder.embed(&[text], head).await.ok()
}

/// Embed a text query into per-token vectors via the multi-vector index's
/// configured xervo model (#122).
///
/// The dense and sparse paths have had this since they shipped; the
/// multi-vector one did not, so `uni.vector.query` on a `List<Vector>` column
/// rejected a string query with "Multi-vector query must be a list of vectors"
/// even with a runtime configured. Only the *error* path was covered by tests,
/// which is why an unwired success path looked the same as a working one.
///
/// `query_prefix` is honoured for the same reason the dense path honours it: a
/// model trained with asymmetric prefixes returns a different vector without
/// one, and silently worse recall is the failure mode.
async fn auto_embed_multi_text(
    host: &QueryProcedureHost,
    label: &str,
    property: &str,
    query_text: &str,
) -> DFResult<Vec<Vec<f32>>> {
    let storage = host.storage();
    let uni_schema = storage.schema_manager().schema();
    let embedding_config = uni_schema
        .declared_vector_index(label, property)
        .and_then(|cfg| cfg.embedding_config.as_ref())
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "Cannot auto-embed: vector index for {label}.{property} has no embedding_config. \
                 Either provide a pre-computed multi-vector or create the index with embedding \
                 options."
            ))
        })?;

    let runtime = host.xervo_runtime().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot auto-embed: Uni-Xervo runtime not configured".to_string(),
        )
    })?;

    let prefixed_query = match &embedding_config.query_prefix {
        Some(prefix) => format!("{prefix}{query_text}"),
        None => query_text.to_string(),
    };

    let vectors = match runtime.multi_vector_embedder(&embedding_config.alias).await {
        Ok(embedder) => {
            embedder
                .embed(&[prefixed_query.as_str()])
                .await
                .map_err(exec_err)?
                .vectors
        }
        Err(per_task_err) => hybrid_head_for_query(
            host,
            &embedding_config.alias,
            &prefixed_query,
            uni_xervo::traits::HeadSet::MULTI_VECTOR,
        )
        .await
        .and_then(|r| r.multi_vector)
        .ok_or_else(|| exec_err(per_task_err))?,
    };

    vectors.into_iter().next().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Embedding service returned no results".to_string(),
        )
    })
}

/// Embed a text query into a `SparseVector` via the sparse index's configured
/// xervo model. The sparse encoder is symmetric (no `query_prefix`), unlike the
/// dense path.
async fn auto_embed_sparse_text(
    host: &QueryProcedureHost,
    label: &str,
    property: &str,
    query_text: &str,
) -> DFResult<uni_sparse_vector::SparseVector> {
    let storage = host.storage();
    let uni_schema = storage.schema_manager().schema();
    let embedding_config = uni_schema
        .declared_sparse_index(label, property)
        .and_then(|cfg| cfg.embedding_config.clone())
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "Cannot auto-embed: sparse index for {label}.{property} has no embedding_config. \
                 Either pass a sparse vector or create the index with embedding options."
            ))
        })?;

    let runtime = host.xervo_runtime().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot auto-embed: Uni-Xervo runtime not configured".to_string(),
        )
    })?;

    let embedder = runtime
        .sparse_embedder(&embedding_config.alias)
        .await
        .map_err(exec_err)?;
    let pairs = embedder
        .embed(&[query_text])
        .await
        .map_err(exec_err)?
        .vectors
        .into_iter()
        .next()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "Sparse embedding service returned no results".to_string(),
            )
        })?;
    uni_sparse_vector::SparseVector::from_pairs(pairs).map_err(|e| {
        crate::typed_error::df_error_with(
            format!("Sparse embedding produced an invalid vector: {e}"),
            e,
        )
    })
}

// ---------------------------------------------------------------------------
// Batch builders
// ---------------------------------------------------------------------------

pub(super) struct HybridScoreContext<'a> {
    pub vec_score_map: &'a HashMap<Vid, f32>,
    pub fts_score_map: &'a HashMap<Vid, f32>,
    /// Raw sparse dot scores by vid (empty when `uni.search` has no `sparse`
    /// property). Reported unnormalized, mirroring `uni.sparse.query`'s `score`.
    pub sparse_score_map: &'a HashMap<Vid, f32>,
    pub fts_max: f32,
    pub metric: &'a DistanceMetric,
}

pub(super) struct BatchBuildCtx<'a> {
    pub yield_items: &'a [(String, Option<String>)],
    pub target_properties: &'a HashMap<String, Vec<String>>,
    pub host: &'a QueryProcedureHost,
    pub schema: &'a SchemaRef,
    pub rerank_ctx: Option<&'a RerankContext>,
}

/// Columnar properties the node yield(s) will actually emit: the union of
/// `target_properties[output]` over every `node`-canonical yield.
///
/// `build_node_yield_columns` emits exactly these props, so restricting the
/// property fetch to this set is lossless while skipping unread heavy columns
/// (issue #134). Returns `Some(empty)` when no node yield narrows to any prop
/// (nothing is emitted, so nothing need be fetched), and `None` -- fetch every
/// property -- when a yield is used as a whole entity (`_all_props`).
fn node_yield_requested_props(batch_ctx: &BatchBuildCtx<'_>) -> Option<Vec<String>> {
    let mut requested: Vec<String> = Vec::new();
    for (name, alias) in batch_ctx.yield_items {
        if map_yield_to_canonical(name) != "node" {
            continue;
        }
        let output_name = alias.as_ref().unwrap_or(name);
        if let Some(props) = batch_ctx.target_properties.get(output_name) {
            // `_all_props` is every property: no projection narrows it.
            if props.iter().any(|p| p == "_all_props") {
                return None;
            }
            for p in props {
                if !requested.contains(p) {
                    requested.push(p.clone());
                }
            }
        }
    }
    Some(requested)
}

/// Load the vertex properties the node yield(s) need, or an empty map when
/// none are needed.
///
/// Returns empty when a rerank stage already materialised the properties (the
/// caller uses `RerankContext::props` instead) or when no yield is
/// node-canonical.
async fn hydrate_node_props(
    vids: &[Vid],
    label: &str,
    batch_ctx: &BatchBuildCtx<'_>,
) -> DFResult<HashMap<Vid, uni_common::Properties>> {
    let has_node_yield = batch_ctx
        .yield_items
        .iter()
        .any(|(name, _)| map_yield_to_canonical(name) == "node");
    if batch_ctx.rerank_ctx.is_some() || !has_node_yield {
        return Ok(HashMap::new());
    }

    let property_manager = batch_ctx.host.property_manager().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "Cannot materialise node properties: property manager not available on host"
                .to_string(),
        )
    })?;
    // Only fetch the properties actually emitted for the node yield(s) —
    // `build_node_yield_columns` emits exactly `target_properties[output]`,
    // so pruning the Lance fetch to that set is lossless and avoids decoding
    // unread heavy columns such as `List(Vector)` (issue #134).
    let requested = node_yield_requested_props(batch_ctx);
    let query_ctx = batch_ctx.host.query_context();
    property_manager
        .get_batch_vertex_props_for_label_projected(
            vids,
            label,
            Some(&query_ctx),
            requested.as_deref(),
        )
        .await
        .map_err(exec_err)
}

fn build_node_yield_columns(
    vids: &[Vid],
    label: &str,
    output_name: &str,
    target_properties: &HashMap<String, Vec<String>>,
    props_map: &HashMap<Vid, uni_common::Properties>,
    label_props: Option<&std::collections::HashMap<String, uni_common::core::schema::PropertyMeta>>,
) -> DFResult<Vec<ArrayRef>> {
    let num_rows = vids.len();
    let mut columns = Vec::new();

    let mut vid_builder = UInt64Builder::with_capacity(num_rows);
    for vid in vids {
        vid_builder.append_value(vid.as_u64());
    }
    columns.push(Arc::new(vid_builder.finish()) as ArrayRef);

    let mut var_builder = StringBuilder::with_capacity(num_rows, num_rows * 20);
    for vid in vids {
        var_builder.append_value(vid.to_string());
    }
    columns.push(Arc::new(var_builder.finish()) as ArrayRef);

    let mut labels_builder = arrow_array::builder::ListBuilder::new(StringBuilder::new());
    for _ in 0..num_rows {
        labels_builder.values().append_value(label);
        labels_builder.append(true);
    }
    columns.push(Arc::new(labels_builder.finish()) as ArrayRef);

    if let Some(props) = target_properties.get(output_name) {
        for prop_name in props {
            let data_type = resolve_property_type(prop_name, label_props);
            let column = crate::query::df_graph::scan::build_property_column_static(
                vids,
                props_map,
                prop_name,
                &data_type,
                BlobEncoding::of_property(prop_name, label_props),
            )
            .map_err(exec_err)?;
            columns.push(column);
        }
    }

    Ok(columns)
}

/// How the raw retrieval number attached to each hit becomes the yielded `score`.
///
/// Vector-style retrieval returns a *distance* (smaller is better), which
/// [`calculate_score`] inverts into a similarity. Full-text retrieval returns a
/// *BM25 relevance* (larger is better), which must be squashed with
/// [`normalize_bm25`] instead — pushing BM25 through the L2 arm of
/// `calculate_score` yields `1/(1+bm25)`, which is strictly *decreasing* in
/// relevance and silently inverts `ORDER BY score DESC`.
#[derive(Clone, Copy)]
pub(crate) enum RetrievalScore<'a> {
    /// Raw value is a distance under `metric`; smaller is better.
    Distance(&'a DistanceMetric),
    /// Raw value is a BM25 relevance; larger is better.
    Bm25 { k: f32 },
}

impl RetrievalScore<'_> {
    /// Map one raw retrieval value onto the yielded `score` scale, where
    /// larger always means "better match".
    pub(crate) fn to_score(self, raw: f32) -> f32 {
        match self {
            RetrievalScore::Distance(metric) => calculate_score(raw, metric),
            RetrievalScore::Bm25 { k } => normalize_bm25(raw, k),
        }
    }
}

async fn build_search_result_batch(
    results: &[(Vid, f32)],
    label: &str,
    scoring: RetrievalScore<'_>,
    batch_ctx: &BatchBuildCtx<'_>,
) -> DFResult<Option<RecordBatch>> {
    let num_rows = results.len();
    let vids: Vec<Vid> = results.iter().map(|(vid, _)| *vid).collect();
    let distances: Vec<f32> = results.iter().map(|(_, d)| *d).collect();

    let retrieval_scores: Vec<f32> = distances.iter().map(|raw| scoring.to_score(*raw)).collect();

    let uni_schema = batch_ctx.host.storage().schema_manager().schema();
    let label_props = uni_schema.label_properties(label);

    let owned_props = hydrate_node_props(&vids, label, batch_ctx).await?;
    let props_map = batch_ctx.rerank_ctx.map_or(&owned_props, |r| &r.props);

    let mut columns: Vec<ArrayRef> = Vec::new();
    for (name, alias) in batch_ctx.yield_items {
        let output_name = alias.as_ref().unwrap_or(name);
        let canonical = map_yield_to_canonical(name);

        match canonical {
            "node" => {
                columns.extend(build_node_yield_columns(
                    &vids,
                    label,
                    output_name,
                    batch_ctx.target_properties,
                    props_map,
                    label_props,
                )?);
            }
            "distance" => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for dist in &distances {
                    builder.append_value(*dist as f64);
                }
                columns.push(Arc::new(builder.finish()));
            }
            "score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for (i, vid) in vids.iter().enumerate() {
                    let score = batch_ctx
                        .rerank_ctx
                        .and_then(|rctx| rctx.scores.get(vid).copied())
                        .unwrap_or(retrieval_scores[i]);
                    builder.append_value(score);
                }
                columns.push(Arc::new(builder.finish()));
            }
            "rerank_score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for vid in &vids {
                    match batch_ctx.rerank_ctx.and_then(|rctx| rctx.scores.get(vid)) {
                        Some(&s) => builder.append_value(s),
                        None => builder.append_null(),
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            "vid" => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                for vid in &vids {
                    builder.append_value(vid.as_u64() as i64);
                }
                columns.push(Arc::new(builder.finish()));
            }
            _ => {
                let mut builder = StringBuilder::with_capacity(num_rows, 0);
                for _ in 0..num_rows {
                    builder.append_null();
                }
                columns.push(Arc::new(builder.finish()));
            }
        }
    }

    let batch = RecordBatch::try_new(batch_ctx.schema.clone(), columns).map_err(arrow_err)?;
    Ok(Some(batch))
}

async fn build_hybrid_search_batch(
    results: &[(Vid, f32)],
    scores: &HybridScoreContext<'_>,
    label: &str,
    batch_ctx: &BatchBuildCtx<'_>,
) -> DFResult<Option<RecordBatch>> {
    let num_rows = results.len();
    let vids: Vec<Vid> = results.iter().map(|(vid, _)| *vid).collect();
    let fused_scores: Vec<f32> = results.iter().map(|(_, s)| *s).collect();

    let uni_schema = batch_ctx.host.storage().schema_manager().schema();
    let label_props = uni_schema.label_properties(label);

    let owned_props = hydrate_node_props(&vids, label, batch_ctx).await?;
    let props_map = batch_ctx.rerank_ctx.map_or(&owned_props, |r| &r.props);

    let mut columns: Vec<ArrayRef> = Vec::new();
    for (name, alias) in batch_ctx.yield_items {
        let output_name = alias.as_ref().unwrap_or(name);
        let canonical = map_yield_to_canonical(name);

        match canonical {
            "node" => {
                columns.extend(build_node_yield_columns(
                    &vids,
                    label,
                    output_name,
                    batch_ctx.target_properties,
                    props_map,
                    label_props,
                )?);
            }
            "vid" => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                for vid in &vids {
                    builder.append_value(vid.as_u64() as i64);
                }
                columns.push(Arc::new(builder.finish()));
            }
            "score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for (i, vid) in vids.iter().enumerate() {
                    let score = batch_ctx
                        .rerank_ctx
                        .and_then(|rctx| rctx.scores.get(vid).copied())
                        .unwrap_or(fused_scores[i]);
                    builder.append_value(score);
                }
                columns.push(Arc::new(builder.finish()));
            }
            "rerank_score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for vid in &vids {
                    match batch_ctx.rerank_ctx.and_then(|rctx| rctx.scores.get(vid)) {
                        Some(&s) => builder.append_value(s),
                        None => builder.append_null(),
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            "vector_score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for vid in &vids {
                    if let Some(&dist) = scores.vec_score_map.get(vid) {
                        let score = calculate_score(dist, scores.metric);
                        builder.append_value(score);
                    } else {
                        builder.append_null();
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            "fts_score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for vid in &vids {
                    if let Some(&raw_score) = scores.fts_score_map.get(vid) {
                        let norm = if scores.fts_max > 0.0 {
                            raw_score / scores.fts_max
                        } else {
                            0.0
                        };
                        builder.append_value(norm);
                    } else {
                        builder.append_null();
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            "sparse_score" => {
                let mut builder = Float32Builder::with_capacity(num_rows);
                for vid in &vids {
                    // Raw dot product, unnormalized — matches `uni.sparse.query`.
                    if let Some(&dot) = scores.sparse_score_map.get(vid) {
                        builder.append_value(dot);
                    } else {
                        builder.append_null();
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            "distance" => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for vid in &vids {
                    if let Some(&dist) = scores.vec_score_map.get(vid) {
                        builder.append_value(dist as f64);
                    } else {
                        builder.append_null();
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            _ => {
                let mut builder = StringBuilder::with_capacity(num_rows, 0);
                for _ in 0..num_rows {
                    builder.append_null();
                }
                columns.push(Arc::new(builder.finish()));
            }
        }
    }

    let batch = RecordBatch::try_new(batch_ctx.schema.clone(), columns).map_err(arrow_err)?;
    Ok(Some(batch))
}

// ---------------------------------------------------------------------------
// Public entry points (called by procedures_plugin)
// ---------------------------------------------------------------------------

/// `uni.vector.query(label, property, query, k, filter?, threshold?, options?)`.
///
/// `k` is required. `threshold`, when given, is a **minimum similarity** on the
/// same scale as the yielded `score` (larger is a better match) — identical on
/// the dense, auto-embedded and multi-vector paths.
pub(crate) async fn run_vector_query(
    host: &QueryProcedureHost,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    const CONTEXT: &str = "uni.vector.query";
    let label = require_string_arg(args, 0, "uni.vector.query", "label")?;
    let property = require_string_arg(args, 1, "uni.vector.query", "property")?;

    let query_val = args.get(2).ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "uni.vector.query: third argument (query) is required".to_string(),
        )
    })?;
    let k = require_int_arg(args, 3, "uni.vector.query", "k")?;
    let filter = extract_optional_filter(args, 4);
    let threshold = extract_optional_threshold(args, 5);
    let query_text = query_val.as_str().map(String::from);

    let storage = host.storage();

    // First-stage multi-vector (ColBERT / MaxSim) retrieval: when the queried
    // property is a `List<Vector>` column, the query is a list of token vectors
    // and the first stage is an exact MaxSim re-score. (The dense +
    // `reranker:'maxsim'` path below is a different call shape: a dense ANN
    // property reranked by a separate multi-vector `reranker_property`.)
    let is_multivector = {
        let sch = storage.schema_manager().schema();
        is_multivector_property(&property, sch.properties.get(&label))
    };

    // Options first: a refused option fails before any embedding or I/O.
    // `over_fetch` is read on the multi-vector path only.
    let mut options = declare_reranker_keys(
        OptionMap::from_value(CONTEXT, args.get(6).unwrap_or(&NO_OPTIONS)).map_err(option_err)?,
    );
    if !is_multivector {
        options =
            options.with_other_mode_key("over_fetch", "a multi-vector (List<Vector>) property");
    }
    let vec_opts = take_vector_query_opts(&mut options).map_err(option_err)?;
    let over_fetch = if is_multivector {
        take_over_fetch(&mut options, MULTIVECTOR_OVER_FETCH as f64).map_err(option_err)?
    } else {
        1.0
    };
    let reranker_config = parse_reranker_options(&mut options, k, None).map_err(option_err)?;
    options.finish().map_err(option_err)?;
    if let Some(rcfg) = reranker_config.as_ref() {
        check_maxsim_property(host, CONTEXT, &label, rcfg)?;
        check_rerank_inputs(CONTEXT, rcfg, query_text.is_some())?;
    }
    // With a reranker, the first stage keeps `reranker_k` candidates for it.
    let first_k = reranker_config.as_ref().map_or(k, |rc| rc.k);

    if is_multivector {
        // The multi-vector `score` is an exact MaxSim *similarity* (higher is
        // better) and `threshold` is a minimum similarity — the same meaning
        // the dense path below uses.
        // A string query is auto-embedded through the index's configured model,
        // matching the dense and sparse paths (#122).
        let queries = match query_text.as_deref() {
            Some(text) => auto_embed_multi_text(host, &label, &property, text).await?,
            None => extract_vector_list(query_val)?,
        };
        let query_ctx = host.query_context();

        // Default Cosine for multi-vector (ColBERT) when the property has no index.
        let metric = {
            let sch = storage.schema_manager().schema();
            sch.declared_vector_index(&label, &property)
                .map(|config| config.metric.clone())
                .unwrap_or(DistanceMetric::Cosine)
        };

        // Lance is a candidate generator; over-fetch (`over_fetch` option, or a
        // default multiple of the first-stage depth) preserves recall before
        // the exact re-rank.
        let retrieval_k = (((first_k as f64) * over_fetch).ceil() as usize).max(first_k);

        let property_manager = host.property_manager().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "Cannot run multi-vector query: property manager not available on host".to_string(),
            )
        })?;

        let (mut results, props) = multivector_rerank(
            storage,
            property_manager,
            &query_ctx,
            &label,
            &property,
            &queries,
            first_k,
            retrieval_k,
            filter.as_deref(),
            vec_opts,
            &metric,
        )
        .await?;

        if let Some(min_sim) = threshold {
            results.retain(|(_, sim)| *sim >= min_sim as f32);
        }
        if results.is_empty() {
            return Ok(Some(create_empty_batch(schema.clone())?));
        }

        // Without a reranker, emit the exact MaxSim similarity as `score` (and
        // reuse the fetched props for node materialisation) by routing through
        // the rerank context, which bypasses `calculate_score`.
        let rerank_ctx = match reranker_config.as_ref() {
            Some(rcfg) => {
                let rerank_query = rcfg
                    .query_override
                    .as_deref()
                    .or(query_text.as_deref())
                    .unwrap_or("");
                let (reranked, ctx) =
                    rerank_candidates(host, results, &label, rerank_query, rcfg, k).await?;
                results = reranked;
                ctx
            }
            None => RerankContext {
                scores: results.iter().copied().collect(),
                props,
            },
        };
        let batch_ctx = BatchBuildCtx {
            yield_items,
            target_properties,
            host,
            schema,
            rerank_ctx: Some(&rerank_ctx),
        };
        return build_search_result_batch(
            &results,
            &label,
            RetrievalScore::Distance(&metric),
            &batch_ctx,
        )
        .await;
    }

    let query_vector: Vec<f32> = if let Some(ref text) = query_text {
        auto_embed_text(host, &label, &property, text).await?
    } else {
        extract_vector(query_val)?
    };

    let query_ctx = host.query_context();
    let mut results = storage
        .vector_search(
            &label,
            &property,
            &query_vector,
            first_k,
            filter.as_deref(),
            vec_opts,
            Some(&query_ctx),
        )
        .await
        .map_err(exec_err)?;

    let schema_manager = storage.schema_manager();
    let uni_schema = schema_manager.schema();
    let metric = uni_schema
        .declared_vector_index(&label, &property)
        .map(|config| config.metric.clone())
        .unwrap_or(DistanceMetric::L2);

    // `threshold` is a **minimum similarity**, on the same scale as the yielded
    // `score`, on every path of this procedure — dense, multi-vector and
    // auto-embedded alike. It used to be a *maximum distance* here only, so the
    // same argument meant opposite things depending on which branch the query
    // took and moving a property to a `List<Vector>` column silently inverted
    // the filter.
    if let Some(min_sim) = threshold {
        results.retain(|(_, dist)| calculate_score(*dist, &metric) >= min_sim as f32);
    }

    if results.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    let (results, rerank_ctx) = apply_rerank(
        host,
        results,
        &label,
        reranker_config.as_ref(),
        query_text.as_deref().unwrap_or(""),
        k,
    )
    .await?;

    let batch_ctx = BatchBuildCtx {
        yield_items,
        target_properties,
        host,
        schema,
        rerank_ctx: rerank_ctx.as_ref(),
    };
    build_search_result_batch(
        &results,
        &label,
        RetrievalScore::Distance(&metric),
        &batch_ctx,
    )
    .await
}

/// `uni.fts.query(label, property, search_term, k, filter?, threshold?, options?)`.
///
/// `k` is required. The yielded `score` is BM25 squashed to `[0, 1)` by
/// `normalize_bm25` (larger is a better match), and `threshold` is a minimum on
/// that same scale. `options.fts_k` tunes the saturation constant, matching
/// `similar_to`.
pub(crate) async fn run_fts_query(
    host: &QueryProcedureHost,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    let label = require_string_arg(args, 0, "uni.fts.query", "label")?;
    let property = require_string_arg(args, 1, "uni.fts.query", "property")?;
    let search_term = require_string_arg(args, 2, "uni.fts.query", "search_term")?;
    let k = require_int_arg(args, 3, "uni.fts.query", "k")?;
    let filter = extract_optional_filter(args, 4);
    let threshold = extract_optional_threshold(args, 5);
    let mut options = declare_reranker_keys(
        OptionMap::from_value("uni.fts.query", args.get(6).unwrap_or(&NO_OPTIONS))
            .map_err(option_err)?,
    );
    let reranker_config =
        parse_reranker_options(&mut options, k, Some(&property)).map_err(option_err)?;
    // BM25 saturation constant, matching `similar_to`'s `fts_k` option so the
    // two full-text entry points report scores on one scale.
    let fts_k = options
        .take_in::<f32, _>(
            "fts_k",
            (std::ops::Bound::Excluded(0.0), std::ops::Bound::Unbounded),
        )
        .map_err(option_err)?
        .unwrap_or(1.0);
    options.finish().map_err(option_err)?;
    if let Some(rcfg) = reranker_config.as_ref() {
        check_maxsim_property(host, "uni.fts.query", &label, rcfg)?;
    }

    let retrieval_k = reranker_config.as_ref().map_or(k, |rc| rc.k);
    let storage = host.storage();
    let query_ctx = host.query_context();

    let mut results = storage
        .fts_search(
            &label,
            &property,
            &search_term,
            retrieval_k,
            filter.as_deref(),
            Some(&query_ctx),
        )
        .await
        .map_err(exec_err)?;

    // `threshold` is a minimum on the *yielded* `score`, so it must be compared
    // on the normalized scale the caller sees — not against the raw BM25 value,
    // which has both a different range and (before the `RetrievalScore::Bm25`
    // fix) the opposite direction.
    if let Some(min_score) = threshold {
        results.retain(|(_, score)| normalize_bm25(*score, fts_k) as f64 >= min_score);
    }

    if results.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    let (results, rerank_ctx) = apply_rerank(
        host,
        results,
        &label,
        reranker_config.as_ref(),
        &search_term,
        k,
    )
    .await?;

    let batch_ctx = BatchBuildCtx {
        yield_items,
        target_properties,
        host,
        schema,
        rerank_ctx: rerank_ctx.as_ref(),
    };
    build_search_result_batch(
        &results,
        &label,
        RetrievalScore::Bm25 { k: fts_k },
        &batch_ctx,
    )
    .await
}

/// The retrieval arms `uni.search` runs, from its `properties` argument.
#[derive(Debug)]
struct SearchArms {
    vector: Option<String>,
    fts: Option<String>,
    sparse: Option<String>,
}

/// Fusion of the arm results, as the options select it.
#[derive(Debug, PartialEq)]
enum Fusion {
    /// Reciprocal rank fusion with constant `k`.
    Rrf { k: usize },
    /// Two-way (vector + fts) weighted sum, `alpha` on the vector arm.
    Weighted2 { alpha: f32 },
    /// Weighted sum over `[vector, fts, sparse]`, per-source normalized.
    Weighted3([f32; 3]),
    /// Min-max normalized weighted sum over `[vector, fts, sparse]`.
    RelativeScore([f32; 3]),
    /// Z-score normalized weighted sum over `[vector, fts, sparse]`.
    Dbsf([f32; 3]),
}

/// `uni.search`'s options, read against the configured arms.
struct SearchOptions {
    fusion: Fusion,
    over_fetch: f64,
    ann: uni_store::VectorQueryOpts,
    sparse_query: Option<uni_sparse_vector::SparseVector>,
    reranker: Option<RerankerConfig>,
}

const SEARCH: &str = "uni.search";
const EQUAL_THIRDS: [f32; 3] = [1.0 / 3.0; 3];

/// Reads the `properties` argument: a map of arms or one property name.
///
/// A bare string names one property used for both dense and FTS; the sparse
/// arm then stays off (it needs `sparse_query`).
///
/// # Errors
///
/// An unknown key, a non-string value, no arm at all, or another type.
fn parse_search_arms(val: &Value) -> Result<SearchArms, OptionError> {
    match val {
        Value::String(prop) => Ok(SearchArms {
            vector: Some(prop.clone()),
            fts: Some(prop.clone()),
            sparse: None,
        }),
        Value::Map(_) => {
            let none = HashMap::new();
            let parent = OptionMap::from_map(SEARCH, &none);
            let mut map = parent.sub_map("properties", std::borrow::Cow::Borrowed(val))?;
            let arms = SearchArms {
                vector: map.take::<String>("vector")?,
                fts: map.take::<String>("fts")?,
                sparse: map.take::<String>("sparse")?,
            };
            map.finish()?;
            if arms.vector.is_none() && arms.fts.is_none() && arms.sparse.is_none() {
                return Err(OptionError::new(
                    SEARCH,
                    Some("properties"),
                    OptionErrorKind::Missing,
                    "argument 'properties' must configure at least one arm: vector, fts or sparse",
                ));
            }
            Ok(arms)
        }
        other => Err(OptionError::new(
            SEARCH,
            Some("properties"),
            OptionErrorKind::WrongType,
            format!(
                "argument 'properties' must be a map {{vector, fts, sparse}} or a property name, got {}",
                other.type_name()
            ),
        )),
    }
}

/// Reads `query_vector`: `null`, or a non-empty list of numbers (or a vector),
/// and only with a vector arm.
///
/// # Errors
///
/// A value of another type, a non-number element, an empty list, or a vector
/// without a vector arm to search.
fn parse_search_query_vector(
    val: Option<&Value>,
    arms: &SearchArms,
) -> Result<Option<Vec<f32>>, OptionError> {
    let refuse =
        |kind, detail: String| OptionError::new(SEARCH, Some("query_vector"), kind, detail);
    let qvec = match val {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Vector(v)) => v.clone(),
        Some(Value::List(items)) => {
            let none = HashMap::new();
            OptionMap::from_map(SEARCH, &none)
                .read::<Vec<f32>>("query_vector", &Value::List(items.clone()))?
        }
        Some(other) => {
            return Err(refuse(
                OptionErrorKind::WrongType,
                format!(
                    "argument 'query_vector' must be a list of numbers or null, got {}",
                    other.type_name()
                ),
            ));
        }
    };
    if qvec.is_empty() {
        return Err(refuse(
            OptionErrorKind::Invalid,
            "argument 'query_vector' is empty; pass null to auto-embed query_text".to_owned(),
        ));
    }
    if arms.vector.is_none() {
        return Err(refuse(
            OptionErrorKind::NotApplicable,
            "argument 'query_vector' needs a vector arm (properties.vector); add one or pass null"
                .to_owned(),
        ));
    }
    Ok(Some(qvec))
}

/// Reads `weights` against the configured arms: `[vector, fts]` without a
/// sparse arm, `[vector, fts, sparse]` with one. Entries are non-negative,
/// not all zero, and 0 for an arm the call does not configure.
fn take_search_weights(
    map: &mut OptionMap<'_>,
    arms: &SearchArms,
) -> Result<Option<[f32; 3]>, OptionError> {
    let Some(w) = map.take::<Vec<f32>>("weights")? else {
        return Ok(None);
    };
    let want = if arms.sparse.is_some() { 3 } else { 2 };
    if w.len() != want {
        let layout = if want == 3 {
            "[vector, fts, sparse] (a sparse arm is configured)"
        } else {
            "[vector, fts] (no sparse arm is configured)"
        };
        return Err(map.invalid(
            "weights",
            format!("must have {want} entries {layout}, got {}", w.len()),
        ));
    }
    if w.iter().any(|x| *x < 0.0) {
        return Err(map.invalid("weights", "entries must be non-negative"));
    }
    if w.iter().all(|x| *x == 0.0) {
        return Err(map.invalid("weights", "entries must not all be zero"));
    }
    let configured = [
        arms.vector.is_some(),
        arms.fts.is_some(),
        arms.sparse.is_some(),
    ];
    for (i, name) in ["vector", "fts", "sparse"]
        .into_iter()
        .enumerate()
        .take(want)
    {
        if !configured[i] && w[i] != 0.0 {
            return Err(map.invalid(
                "weights",
                format!(
                    "entry {i} weighs the {name} arm, which this call does not configure; make it 0"
                ),
            ));
        }
    }
    Ok(Some([w[0], w[1], if want == 3 { w[2] } else { 0.0 }]))
}

/// Reads `uni.search`'s options against the configured arms.
///
/// `method` selects the fusion keys (`rrf_k` for `rrf`; `alpha` / `weights`
/// for `weighted`; `weights` for `relative_score` / `rsf` / `dbsf`); the arms
/// select the rest (ANN knobs need a vector arm, `sparse_query` is required
/// with a sparse arm and refused without one). Two- vs three-way weighted
/// fusion follows the configured sparse arm, never the hits it returns.
///
/// # Errors
///
/// Any key the chosen method and arms do not read, an unknown method, and
/// every mistyped or out-of-range value.
fn parse_search_options(
    options: Option<&Value>,
    arms: &SearchArms,
    k: usize,
) -> Result<SearchOptions, OptionError> {
    let mut map = declare_reranker_keys(OptionMap::from_value(
        SEARCH,
        options.unwrap_or(&NO_OPTIONS),
    )?)
    .with_other_mode_key("rrf_k", "method 'rrf'")
    .with_other_mode_key(
        "alpha",
        "method 'weighted' with no sparse arm (two-way vector + fts fusion)",
    )
    .with_other_mode_key(
        "weights",
        "methods 'weighted', 'relative_score', 'rsf' and 'dbsf'",
    )
    .with_other_mode_key("sparse_query", "a sparse arm (properties.sparse)");
    map = declare_ann_keys(map, "a vector arm (properties.vector)");

    let method = map
        .take_enum(
            "method",
            &["rrf", "weighted", "relative_score", "rsf", "dbsf"],
        )?
        .unwrap_or("rrf");
    map.set_mode(format!("method '{method}'"));
    let fusion = match method {
        "rrf" => Fusion::Rrf {
            k: map.take::<usize>("rrf_k")?.unwrap_or(60),
        },
        "weighted" if arms.sparse.is_none() => {
            let alpha = map.take_in::<f32, _>("alpha", 0.0..=1.0)?;
            let weights = take_search_weights(&mut map, arms)?;
            let alpha = match (alpha, weights) {
                (Some(_), Some(_)) => {
                    return Err(map.invalid(
                        "alpha",
                        "and 'weights' both set the two-way split; give one \
                         (weights [w_v, w_f] mean alpha = w_v / (w_v + w_f))",
                    ));
                }
                (Some(a), None) => a,
                (None, Some(w)) => w[0] / (w[0] + w[1]),
                (None, None) => 0.5,
            };
            Fusion::Weighted2 { alpha }
        }
        "weighted" => {
            Fusion::Weighted3(take_search_weights(&mut map, arms)?.unwrap_or(EQUAL_THIRDS))
        }
        "dbsf" => Fusion::Dbsf(take_search_weights(&mut map, arms)?.unwrap_or(EQUAL_THIRDS)),
        // "relative_score" | "rsf"
        _ => Fusion::RelativeScore(take_search_weights(&mut map, arms)?.unwrap_or(EQUAL_THIRDS)),
    };

    let over_fetch = take_over_fetch(&mut map, 2.0)?;
    let ann = if arms.vector.is_some() {
        take_vector_query_opts(&mut map)?
    } else {
        uni_store::VectorQueryOpts::default()
    };
    let sparse_query = match arms.sparse {
        Some(_) => match map.take_value("sparse_query") {
            Some(v) => Some(extract_sparse_query(SEARCH, "sparse_query", &v)?),
            None => {
                return Err(OptionError::new(
                    SEARCH,
                    Some("sparse_query"),
                    OptionErrorKind::Missing,
                    "option 'sparse_query' is required with a sparse arm (properties.sparse); \
                     give the sparse query vector or remove the arm",
                ));
            }
        },
        None => None,
    };
    let reranker = parse_reranker_options(&mut map, k, arms.fts.as_deref())?;
    map.finish()?;
    Ok(SearchOptions {
        fusion,
        over_fetch,
        ann,
        sparse_query,
        reranker,
    })
}

/// Checks `uni.search`'s `query_text` against the inputs that read it.
///
/// The text is read by the fts arm, by auto-embedding a null `query_vector`
/// for the vector arm, and by a cross-encoder reranker without
/// `reranker_query`. A text none of them reads is refused (it would be
/// dropped), and a reader without a text is refused too. `null` and `''`
/// both mean "no text". Returns the text, empty when none is read.
///
/// # Errors
///
/// A non-empty text nothing reads, or no text where something reads it.
fn check_search_query_text(
    query_text: Option<String>,
    arms: &SearchArms,
    has_query_vector: bool,
    reranker: Option<&RerankerConfig>,
) -> Result<String, OptionError> {
    let refuse = |detail: String| {
        OptionError::new(SEARCH, Some("query_text"), OptionErrorKind::Invalid, detail)
    };
    let mut readers: Vec<&str> = Vec::new();
    if arms.fts.is_some() {
        readers.push("the fts arm (properties.fts)");
    }
    if arms.vector.is_some() && !has_query_vector {
        readers.push("auto-embedding for the vector arm (query_vector is null)");
    }
    if let Some(r) = reranker
        && r.alias != MAXSIM_RERANKER
        && r.query_override.is_none()
    {
        readers.push("the cross-encoder reranker (no reranker_query)");
    }
    match query_text.filter(|t| !t.is_empty()) {
        Some(text) if readers.is_empty() => Err(refuse(format!(
            "argument 'query_text' ({text:?}) is read by nothing in this call: there is no \
             fts arm (properties.fts), nothing to auto-embed (a query_vector is given, or \
             there is no vector arm) and no cross-encoder reranker without reranker_query; \
             pass null, or add the fts arm that should search it"
        ))),
        Some(text) => Ok(text),
        None if readers.is_empty() => Ok(String::new()),
        None => Err(refuse(format!(
            "argument 'query_text' is null or empty, but {} reads it; pass the text{}",
            readers.join(" and "),
            if arms.vector.is_some() && !has_query_vector {
                ", or a query_vector"
            } else {
                ""
            }
        ))),
    }
}

/// `uni.search(label, properties, query_text, query_vector?, k, filter?, options?)`.
pub(crate) async fn run_hybrid_search(
    host: &QueryProcedureHost,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    let label = require_string_arg(args, 0, "uni.search", "label")?;

    let properties_val = args.get(1).ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(
            "uni.search: second argument (properties) is required".to_string(),
        )
    })?;
    let arms = parse_search_arms(properties_val).map_err(option_err)?;
    let query_text = match args.get(2) {
        None | Some(Value::Null) => None,
        Some(_) => Some(require_string_arg(args, 2, "uni.search", "query_text")?),
    };
    let query_vector = parse_search_query_vector(args.get(3), &arms).map_err(option_err)?;
    let k = require_int_arg(args, 4, "uni.search", "k")?;
    let filter = extract_optional_filter(args, 5);
    let SearchOptions {
        fusion,
        over_fetch,
        ann,
        sparse_query,
        reranker: reranker_config,
    } = parse_search_options(args.get(6), &arms, k).map_err(option_err)?;
    if let Some(rcfg) = reranker_config.as_ref() {
        check_maxsim_property(host, "uni.search", &label, rcfg)?;
    }
    let query_text = check_search_query_text(
        query_text,
        &arms,
        query_vector.is_some(),
        reranker_config.as_ref(),
    )
    .map_err(option_err)?;
    let SearchArms {
        vector: vector_prop,
        fts: fts_prop,
        sparse: sparse_prop,
    } = arms;

    let over_fetch_k = ((k as f64) * over_fetch).ceil() as usize;
    let effective_retrieval_k = reranker_config
        .as_ref()
        .map_or(over_fetch_k, |rc| rc.k.max(over_fetch_k));

    let storage = host.storage();
    let query_ctx = host.query_context();

    let mut vector_results: Vec<(Vid, f32)> = Vec::new();
    if let Some(ref vec_prop) = vector_prop {
        let qvec = if let Some(ref v) = query_vector {
            v.clone()
        } else {
            // Propagate an auto-embed failure instead of swallowing it to an
            // empty vector. Swallowing left `qvec` empty, silently skipping the
            // dense arm so hybrid search degraded to FTS-only with no error —
            // inconsistent with the fts/sparse arms below, which use `?`.
            auto_embed_text(host, &label, vec_prop, &query_text).await?
        };

        vector_results = storage
            .vector_search(
                &label,
                vec_prop,
                &qvec,
                effective_retrieval_k,
                filter.as_deref(),
                ann,
                Some(&query_ctx),
            )
            .await
            .map_err(exec_err)?;
    }

    let mut fts_results: Vec<(Vid, f32)> = Vec::new();
    if let Some(ref fts_prop) = fts_prop {
        fts_results = storage
            .fts_search(
                &label,
                fts_prop,
                &query_text,
                effective_retrieval_k,
                filter.as_deref(),
                Some(&query_ctx),
            )
            .await
            .map_err(exec_err)?;
    }

    // Sparse arm: a `sparse` property plus the required `options.sparse_query`
    // (a `SparseVector` or `{indices, values}` map). Reuse `sparse_rerank` so the
    // arm inherits the same flushed∪L0 / MVCC / tombstone / filter correctness
    // as `uni.sparse.query`.
    let mut sparse_results: Vec<(Vid, f32)> = Vec::new();
    if let (Some(sparse_prop), Some(sparse_query)) = (sparse_prop.as_ref(), sparse_query.as_ref()) {
        let property_manager = host.property_manager().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "uni.search: sparse arm requires a property manager on the host".to_string(),
            )
        })?;
        let (scored, _props) = sparse_rerank(
            storage,
            property_manager,
            &query_ctx,
            &label,
            sparse_prop,
            sparse_query,
            effective_retrieval_k,
            effective_retrieval_k,
            filter.as_deref(),
        )
        .await?;
        sparse_results = scored;
    }

    use crate::query::fusion::NormKind;
    let sources = |w: [f32; 3]| {
        [
            (vector_results.as_slice(), w[0], NormKind::DistanceToSim),
            (fts_results.as_slice(), w[1], NormKind::ScoreByMax),
            (sparse_results.as_slice(), w[2], NormKind::ScoreByMax),
        ]
    };
    let fused_results = match fusion {
        // Two-way weighted: chosen because no sparse arm is configured.
        Fusion::Weighted2 { alpha } => {
            crate::query::fusion::fuse_weighted(&vector_results, &fts_results, alpha)
        }
        // Three-way weighted with per-source normalization.
        Fusion::Weighted3(w) => crate::query::fusion::fuse_weighted_sources(&sources(w)),
        // Relative-score fusion: per-source min-max normalize to [0, 1] then
        // weighted-sum across all sources. Distinct from `weighted` in that it
        // always min-max normalizes every source uniformly (never the two-way
        // `alpha` shim).
        Fusion::RelativeScore(w) => crate::query::fusion::fuse_weighted_sources(&sources(w)),
        // Distribution-Based Score Fusion: per-source z-score normalize (robust
        // to a single outlier stretching one list) then sum. Equal weights make
        // it a plain z-sum (uniform scaling is rank-invariant).
        Fusion::Dbsf(w) => crate::query::fusion::fuse_dbsf(&sources(w)),
        Fusion::Rrf { k: rrf_k } => crate::query::fusion::fuse_rrf_multi(
            &[&vector_results, &fts_results, &sparse_results],
            rrf_k,
        ),
    };

    let (final_results, rerank_ctx) = if let Some(ref rcfg) = reranker_config {
        let candidates: Vec<_> = fused_results.into_iter().take(rcfg.k).collect();
        if candidates.is_empty() {
            return Ok(Some(create_empty_batch(schema.clone())?));
        }
        let reranker_query = rcfg.query_override.as_deref().unwrap_or(&query_text);
        let (reranked, ctx) =
            rerank_candidates(host, candidates, &label, reranker_query, rcfg, k).await?;
        (reranked, Some(ctx))
    } else {
        let results: Vec<_> = fused_results.into_iter().take(k).collect();
        (results, None)
    };

    if final_results.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    let vec_score_map: HashMap<Vid, f32> = vector_results.iter().cloned().collect();
    let fts_score_map: HashMap<Vid, f32> = fts_results.iter().cloned().collect();
    let sparse_score_map: HashMap<Vid, f32> = sparse_results.iter().cloned().collect();
    let fts_max = fts_results.iter().map(|(_, s)| *s).fold(0.0f32, f32::max);

    let uni_schema = storage.schema_manager().schema();
    let metric = vector_prop
        .as_ref()
        .and_then(|vp| {
            uni_schema
                .declared_vector_index(&label, vp)
                .map(|config| config.metric.clone())
        })
        .unwrap_or(DistanceMetric::L2);

    let score_ctx = HybridScoreContext {
        vec_score_map: &vec_score_map,
        fts_score_map: &fts_score_map,
        sparse_score_map: &sparse_score_map,
        fts_max,
        metric: &metric,
    };

    let batch_ctx = BatchBuildCtx {
        yield_items,
        target_properties,
        host,
        schema,
        rerank_ctx: rerank_ctx.as_ref(),
    };
    build_hybrid_search_batch(&final_results, &score_ctx, &label, &batch_ctx).await
}
