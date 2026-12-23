// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.algo.*` adapter wrapping the static
//! [`uni_algo::algo::AlgorithmRegistry`].
//!
//! One `AlgorithmProcedureAdapter` is registered per algorithm at startup
//! time. The adapter stores the algorithm's [`AlgoProcedure`] handle
//! directly, plus a cached [`ProcedureSignature`] derived from the
//! algorithm's signature. At invocation time the adapter downcasts the
//! [`ProcedureContext::host`] to [`QueryProcedureHost`], rebuilds an
//! [`AlgoContext`] from the host snapshot (mirroring the legacy
//! `execute_algo_procedure` in `procedure_call.rs`), drives the algo
//! stream to completion, and converts rows into a single Arrow
//! [`RecordBatch`].
//!
//! This is the M4 transitional adapter. M5c.1 will replace each wrapped
//! algorithm with a proper `AlgorithmProvider` implementation, and the
//! static `AlgorithmRegistry` will retire.
//!
//! **M5c.2 (2026-05-24):** the adapter now discriminates between two
//! call shapes by inspecting the JSON shape of `args[0]`:
//!
//! - **Legacy** — `args[0]` is a JSON `Array` (the `nodeLabels` list).
//!   The full positional arg vector is forwarded to
//!   `AlgoProcedure::execute` unchanged. The first call per `QName`
//!   per process emits a `tracing::warn!` flagged "legacy-arity";
//!   subsequent calls are silent.
//! - **V2 `(graphRef, config)`** — `args[0]` is a JSON `Object`. The
//!   adapter parses `graphRef` via [`uni_algo::parse_graph_ref`] into a
//!   [`ProjectionInput`], synthesises the algorithm's internal positional
//!   arg vector from `Native` variants (label/edge lists + per-optional-
//!   arg lookups into `config`), and forwards to the same
//!   `AlgoProcedure::execute`. `Cypher` runs the inner queries through
//!   `QueryProcedureHost::execute_inner_query`; `Named` resolves the
//!   stored projection via the per-`StorageManager` `ProjectionStore`.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::scalar::ScalarValue;
use futures::StreamExt;
use uni_algo::algo::AlgorithmRegistry;
use uni_algo::algo::procedures::{AlgoContext, AlgoProcedure, AlgoResultRow, ValueType};
use uni_algo::{ProjectionInput, parse_embedded_graph_ref, parse_graph_ref_in};
use uni_common::Value;
use uni_common::options::{FromOption, OptionError, OptionErrorKind, OptionMap};
use uni_plugin::traits::procedure::{
    ArgNames, GraphReads, NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin,
    ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName, SideEffects};

use crate::procedures_plugin::host_args::naming_arg;
use crate::query::df_graph::common::exec_err;
use crate::query::df_graph::procedure_call::{
    algo_yield_field, build_typed_column, json_to_value, value_type_to_arrow,
};
use crate::query::executor::procedure_host::QueryProcedureHost;

// Rust guideline compliant

/// `ProcedurePlugin` wrapping a single [`AlgoProcedure`] from the
/// static `AlgorithmRegistry`.
struct AlgorithmProcedureAdapter {
    proc: Arc<dyn AlgoProcedure>,
    /// Cached `uni-plugin` signature derived once at register time.
    signature: ProcedureSignature,
    /// Cached `uni-algo` yields (for `AlgoResultRow` column index
    /// lookup at row-projection time).
    algo_yields: Vec<(&'static str, ValueType)>,
}

impl std::fmt::Debug for AlgorithmProcedureAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlgorithmProcedureAdapter")
            .field("name", &self.proc.name())
            .finish()
    }
}

impl ProcedurePlugin for AlgorithmProcedureAdapter {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .and_then(|h| h.as_any().downcast_ref::<QueryProcedureHost>())
            .ok_or_else(|| {
                FnError::new(
                    0x701,
                    "uni.algo.*: requires QueryProcedureHost (host not bound on ProcedureContext)",
                )
            })?;

        // ColumnarValue → serde_json::Value, matching the legacy
        // `execute_algo_procedure` conversion. Scalars convert
        // directly; complex types (List/Map/etc) are encoded as
        // LargeBinary JSON by `procedure_call::value_to_columnar` and
        // are deserialized here back to JSON values so algos that take
        // `Vec<String>` (label lists, etc.) see the proper shape.
        let raw_args: Vec<serde_json::Value> = args
            .iter()
            .map(|cv| match cv {
                ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(b)))
                | ColumnarValue::Scalar(ScalarValue::Binary(Some(b))) => {
                    // An argument that will not decode is malformed, not null.
                    // JSON `null` is a legal argument value, so substituting it
                    // let the procedure run on an argument the caller never
                    // passed (#233 class) — `graphRef` in particular would fall
                    // through to `V2Plan::Direct` and report a signature error
                    // naming the wrong cause.
                    serde_json::from_slice::<serde_json::Value>(b).map_err(|e| {
                        FnError::new(0x821, format!("procedure argument decode failed: {e}"))
                    })
                }
                ColumnarValue::Scalar(s) => Ok(serde_json::Value::from(scalar_value_to_uni_value(
                    s.clone(),
                ))),
                ColumnarValue::Array(_) => Ok(serde_json::Value::Null),
            })
            .collect::<Result<_, FnError>>()?;

        // M5c.5: only the V2 `(graphRef, config)` shape is accepted at
        // the public Cypher entry. A JSON-Object first arg is parsed as
        // `graphRef`; anything else (positional vid args for procedures
        // like `shortestPath`, or empty arg lists) falls through to
        // `V2Plan::Direct` and is validated by the procedure's own
        // signature. The legacy `(['L'], ['E'], ...)` array form is
        // gone — callers must use the map shape.
        let plan = match raw_args.first() {
            Some(v) if v.is_object() && self.proc.wants_native_terminals() => {
                let refusal = native_terminals_refusal(self.proc.name(), self.proc.as_ref());
                return Err(FnError::new(0x820, refusal.to_string()).with_cause(refusal));
            }
            Some(v) if v.is_object() => {
                let projection = parse_graph_ref_in(&format!("{} graphRef", self.proc.name()), v)
                    .map_err(|e| {
                    FnError::new(0x820, format!("graphRef parse: {e}")).with_cause(e)
                })?;
                let config = raw_args
                    .get(1)
                    .cloned()
                    .unwrap_or_else(|| serde_json::Value::Object(Default::default()));
                V2Plan::from_projection(
                    self.proc.name(),
                    self.proc.as_ref(),
                    projection,
                    config,
                    host,
                )?
            }
            _ => V2Plan::Direct(raw_args),
        };

        // Build AlgoContext with L0 visibility, mirroring
        // `procedure_call.rs::execute_algo_procedure` lines 1244-1258.
        let l0_mgr = host.l0_context().read_view();
        let algo_ctx = AlgoContext::new(Arc::clone(host.storage()), l0_mgr)
            .with_property_manager(host.property_manager().cloned());

        let proc = Arc::clone(&self.proc);
        let algo_yields = self.algo_yields.clone();
        let plugin_yields = self.signature.yields.clone();
        let host = host.clone();
        let algo_name = self.proc.name().to_owned();

        // Drive the algo stream off-thread via a tokio task and pipe
        // RecordBatches into a one-shot channel; wrap as a
        // RecordBatchStreamAdapter for DataFusion.
        let out_schema = Arc::new(Schema::new(plugin_yields.clone()));

        let stream = futures::stream::once(async move {
            let mut algo_stream = match plan {
                V2Plan::Direct(args) => {
                    if proc.wants_native_terminals() {
                        // Cypher-path family: algorithm builds its own
                        // projection from the edge-type schema or
                        // per-call terminals. No projection arg.
                        proc.execute_with_native_terminals(algo_ctx, args)
                    } else {
                        // Standard `(nodeLabels, edgeTypes, …)` shape:
                        // host materialises the projection here and
                        // routes through the V2 entry point.
                        let projection =
                            uni_algo::algo::procedure_template::build_projection_from_direct_args(
                                proc.as_ref(),
                                &algo_ctx,
                                &args,
                            )
                            .await
                            .map_err(|e| {
                                crate::typed_error::df_error_with(
                                    format!("{algo_name}: Direct projection build failed: {e}"),
                                    e,
                                )
                            })?;
                        proc.execute_with_projection(algo_ctx, args, projection)
                    }
                }
                V2Plan::Cypher {
                    node_query,
                    edge_query,
                    weight_column,
                    include_reverse,
                    args,
                } => {
                    // Materialise the projection by running the two
                    // inner queries against the outer L0 snapshot.
                    let inner_params = uni_common::Params::new();
                    let node_rows = host
                        .execute_caller_query(&node_query, &inner_params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::df_error_with(
                                format!("{algo_name}: Cypher projection node query failed: {e}"),
                                e,
                            )
                        })?;
                    let edge_rows = host
                        .execute_caller_query(&edge_query, &inner_params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::df_error_with(
                                format!("{algo_name}: Cypher projection edge query failed: {e}"),
                                e,
                            )
                        })?;
                    let projection = uni_algo::algo::projection::GraphProjection::from_rows(
                        &node_rows,
                        &edge_rows,
                        weight_column.as_deref(),
                        include_reverse,
                    )
                    .map_err(|e| {
                        crate::typed_error::df_error_with(
                            format!("{algo_name}: Cypher projection schema: {e}"),
                            e,
                        )
                    })?;
                    proc.execute_with_projection(algo_ctx, args, projection)
                }
                V2Plan::Named { projection, args } => {
                    // ProjectionStore returned an Arc<GraphProjection>;
                    // try_unwrap so we move the projection into the
                    // algorithm when no other reader holds it, else
                    // clone the inner contents.
                    let owned = Arc::try_unwrap(projection).unwrap_or_else(|arc| (*arc).clone());
                    proc.execute_with_projection(algo_ctx, args, owned)
                }
            };
            let mut rows: Vec<AlgoResultRow> = Vec::new();
            while let Some(row_res) = algo_stream.next().await {
                if rows.len().is_multiple_of(1000) {
                    host.check_timeout().map_err(exec_err)?;
                }
                let row = row_res.map_err(exec_err)?;
                rows.push(row);
            }
            build_algo_record_batch(&rows, &algo_yields, &plugin_yields)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

/// Dispatch shape for the V2 `(graphRef, config)` adapter path.
///
/// Native and legacy resolve to [`V2Plan::Direct`] (just forward the
/// positional vector to `AlgoProcedure::execute`); Cypher carries the
/// inner queries so the async stream can materialise the projection
/// before calling [`AlgoProcedure::execute_with_projection`]; Named
/// carries the stored projection looked up from `ProjectionStore`.
enum V2Plan {
    /// Positional arg vector ready for `AlgoProcedure::execute`.
    Direct(Vec<serde_json::Value>),
    /// Cypher projection — inner queries deferred to the async path.
    Cypher {
        node_query: String,
        edge_query: String,
        weight_column: Option<String>,
        include_reverse: bool,
        /// Argument vector for `execute_with_projection`: positions 0
        /// and 1 are empty arrays (placeholders for `nodeLabels` /
        /// `edgeTypes`); positions 2.. are the algorithm-specific
        /// args drawn from `config`.
        args: Vec<serde_json::Value>,
    },
    /// Pre-materialised projection from `ProjectionStore`.
    Named {
        /// Projection looked up from the store.
        projection: Arc<uni_algo::algo::GraphProjection>,
        /// Argument vector for `execute_with_projection`.
        args: Vec<serde_json::Value>,
    },
}

impl V2Plan {
    /// Decide which `V2Plan` variant a parsed [`ProjectionInput`] maps
    /// to and prepare the positional argument vector the algorithm
    /// will see.
    ///
    /// Every input is consumed or refused here, before any projection is
    /// built: config keys through [`build_arg_vec`], the `graphRef` weight by
    /// routing it to the algorithm's weight argument, and `includeReverse`
    /// against the reverse adjacency the algorithm reads.
    fn from_projection(
        algo_name: &str,
        proc: &dyn AlgoProcedure,
        projection: ProjectionInput,
        config: serde_json::Value,
        host: &QueryProcedureHost,
    ) -> Result<Self, FnError> {
        use serde_json::Value as J;

        let refused = |e: OptionError| FnError::new(0x820, e.to_string()).with_cause(e);
        let config_obj = match config {
            J::Object(m) => m,
            J::Null => serde_json::Map::new(),
            other => {
                return Err(refused(OptionError::new(
                    algo_name,
                    None,
                    OptionErrorKind::NotAMap,
                    format!("config must be a map, got {other}"),
                )));
            }
        };

        match projection {
            ProjectionInput::Native {
                node_labels,
                edge_types,
                weight_property,
                include_reverse,
            } => {
                let source = GraphSource::Native {
                    weight_property: weight_property.as_deref(),
                };
                let args = build_arg_vec(
                    algo_name,
                    proc,
                    node_labels,
                    edge_types,
                    &config_obj,
                    &source,
                )
                .map_err(refused)?;
                check_include_reverse(algo_name, proc, include_reverse, &args).map_err(refused)?;
                Ok(V2Plan::Direct(args))
            }
            ProjectionInput::Cypher {
                node_query,
                edge_query,
                weight_column,
                include_reverse,
            } => {
                let source = GraphSource::Cypher {
                    weight_column: weight_column.as_deref(),
                };
                // Positions 0/1 are empty placeholders; `execute_with_projection`
                // ignores them.
                let args = build_arg_vec(
                    algo_name,
                    proc,
                    Vec::new(),
                    Vec::new(),
                    &config_obj,
                    &source,
                )
                .map_err(refused)?;
                let include_reverse =
                    check_include_reverse(algo_name, proc, include_reverse, &args)
                        .map_err(refused)?;
                Ok(V2Plan::Cypher {
                    node_query,
                    edge_query,
                    weight_column,
                    include_reverse,
                    args,
                })
            }
            ProjectionInput::Named { name } => {
                let entry = host
                    .stored_projection(algo_name, &name)
                    .map_err(|e| {
                        crate::typed_error::fn_error_with(0x822, format!("{algo_name}: {e}"), e)
                    })?
                    .ok_or_else(|| {
                        FnError::new(
                            0x822,
                            format!(
                                "{algo_name}: no projection named `{name}` \
                                 in the ProjectionStore; call `uni.graph.project` first"
                            ),
                        )
                    })?;
                let source = GraphSource::Named {
                    name: &name,
                    has_weights: entry.projection.has_weights(),
                };
                let args = build_arg_vec(
                    algo_name,
                    proc,
                    Vec::new(),
                    Vec::new(),
                    &config_obj,
                    &source,
                )
                .map_err(refused)?;
                // An empty edge set has no in-edges either way; otherwise an
                // edge set without a reverse CSR was projected without one.
                let built_without_reverse =
                    entry.projection.edge_count() > 0 && !entry.projection.has_reverse();
                if built_without_reverse && proc.reverse_adjacency(&args[2..]) {
                    return Err(refused(OptionError::new(
                        algo_name,
                        Some("includeReverse"),
                        OptionErrorKind::Invalid,
                        format!(
                            "projection '{name}' was built with includeReverse: false, but \
                             {algo_name} reads in-edges; project it again with \
                             includeReverse: true"
                        ),
                    )));
                }
                Ok(V2Plan::Named {
                    projection: entry.projection,
                    args,
                })
            }
        }
    }
}

/// Where an algorithm's graph comes from, as [`build_arg_vec`] sees it.
enum GraphSource<'a> {
    /// Native `graphRef`: `weightProperty` names an edge property.
    Native { weight_property: Option<&'a str> },
    /// Cypher `graphRef`: `weightColumn` names a column of the edge query.
    Cypher { weight_column: Option<&'a str> },
    /// Named projection: its weights were fixed by `uni.graph.project`.
    Named { name: &'a str, has_weights: bool },
}

/// The refusal for a `graphRef` map passed to an algorithm that takes
/// positional terminals (`shortestPath`, `astar`, `allSimplePaths`).
fn native_terminals_refusal(algo_name: &str, proc: &dyn AlgoProcedure) -> OptionError {
    let sig = proc.signature();
    let names: Vec<&str> = sig
        .args
        .iter()
        .map(|(n, _)| *n)
        .chain(sig.optional_args.iter().map(|(n, _, _)| *n))
        .collect();
    OptionError::new(
        algo_name,
        None,
        OptionErrorKind::Invalid,
        format!(
            "{algo_name} does not take a graphRef map; call it with positional arguments ({})",
            names.join(", ")
        ),
    )
}

/// Refuse an `includeReverse` that contradicts the reverse adjacency the
/// algorithm reads, and return the value the projection is built with.
///
/// `args` is the full argument vector from [`build_arg_vec`].
///
/// # Errors
///
/// An [`OptionError`] when `given` is `Some` and differs from
/// [`AlgoProcedure::reverse_adjacency`]. Honouring `false` would drop the
/// in-edges an algorithm such as PageRank pulls through, silently; `true` on
/// an algorithm that reads out-edges only would be accepted and unused.
fn check_include_reverse(
    algo_name: &str,
    proc: &dyn AlgoProcedure,
    given: Option<bool>,
    args: &[serde_json::Value],
) -> Result<bool, OptionError> {
    let needed = proc.reverse_adjacency(args.get(2..).unwrap_or_default());
    match given {
        Some(v) if v != needed => {
            let reads = if needed {
                "reads in-edges"
            } else {
                "reads out-edges only"
            };
            let by_direction = proc
                .signature()
                .optional_args
                .iter()
                .any(|(n, _, _)| *n == "direction");
            let hint = if by_direction {
                "; it follows option 'direction', so set direction instead"
            } else {
                ""
            };
            Err(OptionError::new(
                algo_name,
                Some("includeReverse"),
                OptionErrorKind::Invalid,
                format!(
                    "graphRef option 'includeReverse' is {v}, but {algo_name} {reads} and \
                     builds its projection with includeReverse: {needed}; remove includeReverse \
                     from the graphRef{hint}"
                ),
            ))
        }
        _ => Ok(needed),
    }
}

/// Assemble the positional argument vector for an algorithm from the
/// `(graphRef, config)` shape.
///
/// Reads every algorithm-specific argument of the algorithm's signature
/// (required and optional, in declared order) from `config` by name,
/// type-checked by its declared [`ValueType`], and fills unsupplied optional
/// arguments with their declared defaults. The `graphRef` weight is routed to
/// the algorithm's weight argument ([`AlgoProcedure::weight_arg`]). Every
/// config key the algorithm does not read is refused, naming the key and
/// listing the accepted ones.
///
/// # Errors
///
/// An [`OptionError`] (display tagged `InvalidOption:`) for a refused,
/// unknown, mistyped or missing key, for a `graphRef` weight on an algorithm
/// that reads no edge weights, and for a weight given twice with two values.
fn build_arg_vec(
    algo_name: &str,
    proc: &dyn AlgoProcedure,
    node_labels: Vec<String>,
    edge_types: Vec<String>,
    config: &serde_json::Map<String, serde_json::Value>,
    source: &GraphSource<'_>,
) -> Result<Vec<serde_json::Value>, OptionError> {
    use serde_json::Value as J;

    for (key, reason) in proc.refused_keys() {
        if config.contains_key(*key) {
            return Err(OptionError::new(
                algo_name,
                Some(key),
                OptionErrorKind::Invalid,
                format!("option '{key}' is not supported: {reason}"),
            ));
        }
    }

    let weight_arg = proc.weight_arg();
    let graph_weight = match source {
        GraphSource::Native {
            weight_property: Some(_),
        } => Some("weightProperty"),
        GraphSource::Cypher {
            weight_column: Some(_),
        } => Some("weightColumn"),
        _ => None,
    };
    if let (None, Some(key)) = (weight_arg, graph_weight) {
        return Err(OptionError::new(
            algo_name,
            Some(key),
            OptionErrorKind::Invalid,
            format!(
                "graphRef option '{key}' is not supported: {algo_name} reads no edge weights; \
                 remove it"
            ),
        ));
    }

    let mut opts = OptionMap::from_json_map(algo_name, config)?;
    let sig = proc.signature();
    let mut out: Vec<J> = Vec::with_capacity(sig.args.len() + sig.optional_args.len());
    out.push(J::Array(node_labels.into_iter().map(J::String).collect()));
    out.push(J::Array(edge_types.into_iter().map(J::String).collect()));

    // `sig.args[0..2]` are the `nodeLabels` / `relationshipTypes` slots
    // filled above; the rest are required algorithm-specific arguments.
    let specific = sig
        .args
        .iter()
        .skip(2)
        .map(|(name, ty)| (*name, *ty, None))
        .chain(
            sig.optional_args
                .iter()
                .map(|(name, ty, default)| (*name, *ty, Some(default))),
        );
    for (name, ty, default) in specific {
        let required = default.is_none();
        let value = if weight_arg == Some(name) {
            weight_arg_value(algo_name, &mut opts, name, required, source)?
        } else {
            take_arg(&mut opts, name, ty, required)?
        };
        out.push(match (value, default) {
            (Some(v), _) => v,
            (None, Some(d)) => d.clone(),
            // `take_arg` and `weight_arg_value` refuse a missing required
            // argument; nothing reaches here without a value.
            (None, None) => J::Null,
        });
    }
    opts.finish()?;
    Ok(out)
}

/// Take argument `name` from `opts`, converted by its declared type.
fn take_arg(
    opts: &mut OptionMap<'_>,
    name: &str,
    ty: ValueType,
    required: bool,
) -> Result<Option<serde_json::Value>, OptionError> {
    use serde_json::Value as J;

    fn read<T: FromOption>(
        opts: &mut OptionMap<'_>,
        name: &str,
        required: bool,
    ) -> Result<Option<T>, OptionError> {
        if required {
            opts.require::<T>(name).map(Some)
        } else {
            opts.take::<T>(name)
        }
    }
    Ok(match ty {
        ValueType::Int => read::<i64>(opts, name, required)?.map(J::from),
        ValueType::Float => read::<f64>(opts, name, required)?.map(J::from),
        ValueType::String => read::<String>(opts, name, required)?.map(J::String),
        ValueType::Bool => read::<bool>(opts, name, required)?.map(J::Bool),
        ValueType::List => read::<Vec<Value>>(opts, name, required)?
            .map(|items| J::Array(items.into_iter().map(J::from).collect())),
        // Node ids (integer or id string), maps and `Any` are checked by the
        // algorithm's own `to_config`.
        _ => read::<Value>(opts, name, required)?.map(J::from),
    })
}

/// Resolve the algorithm's weight argument `name` from the config and the
/// `graphRef` weight.
///
/// - Native: the `graphRef` `weightProperty` fills the argument; the config
///   may repeat it, but not with another value.
/// - Cypher: weights come from the edge query's `weightColumn`; a config
///   weight property would never be read, so it is refused unless it repeats
///   the column name.
/// - Named: the projection carries the weights it was built with, so a config
///   weight property is refused.
fn weight_arg_value(
    algo_name: &str,
    opts: &mut OptionMap<'_>,
    name: &str,
    required: bool,
    source: &GraphSource<'_>,
) -> Result<Option<serde_json::Value>, OptionError> {
    let given = opts.take::<String>(name)?;
    let disagree = |opts: &OptionMap<'_>, config: &str, key: &str, graph: &str| {
        opts.invalid(
            name,
            format!(
                "('{config}') disagrees with the graphRef's {key} ('{graph}'); give the weight once"
            ),
        )
    };
    let chosen = match source {
        GraphSource::Native { weight_property } => match (given, weight_property) {
            (Some(c), Some(g)) if c != *g => {
                return Err(disagree(opts, &c, "weightProperty", g));
            }
            (c, g) => c.or_else(|| g.map(str::to_owned)),
        },
        GraphSource::Cypher { weight_column } => match (given, weight_column) {
            (Some(_), None) => {
                return Err(opts.invalid(
                    name,
                    "is not read with a Cypher graphRef: edge weights come from the edge query; \
                     return the weight as a column and name it in the graphRef's weightColumn",
                ));
            }
            (Some(c), Some(g)) if c != *g => {
                return Err(disagree(opts, &c, "weightColumn", g));
            }
            (_, g) => g.map(str::to_owned),
        },
        GraphSource::Named {
            name: projection,
            has_weights,
        } => {
            if given.is_some() {
                return Err(opts.invalid(
                    name,
                    format!(
                        "is not read with a Named graphRef: projection '{projection}' carries \
                         the weights it was built with; pass weightProperty to uni.graph.project"
                    ),
                ));
            }
            // The argument only names the property a Native projection reads;
            // the stored weights stand in for it.
            (required && *has_weights).then(String::new)
        }
    };
    match chosen {
        Some(s) => Ok(Some(serde_json::Value::String(s))),
        None if required => {
            let detail = match source {
                GraphSource::Native { .. } => {
                    format!("option '{name}' is required (or give the graphRef's weightProperty)")
                }
                GraphSource::Cypher { .. } => format!(
                    "{algo_name} needs edge weights: return them as a column of the edge query \
                     and name it in the graphRef's weightColumn"
                ),
                GraphSource::Named {
                    name: projection, ..
                } => format!(
                    "{algo_name} needs edge weights, but projection '{projection}' was built \
                     without weightProperty; project it again with weightProperty"
                ),
            };
            Err(OptionError::new(
                algo_name,
                Some(name),
                OptionErrorKind::Missing,
                detail,
            ))
        }
        None => Ok(None),
    }
}

/// Convert a DataFusion `ScalarValue` into a `uni_common::Value` for the
/// algo crate. Covers the primitives the algo CALL signatures use; falls
/// back to `Null` for other shapes (algos don't currently take complex
/// arg types).
fn scalar_value_to_uni_value(sv: ScalarValue) -> Value {
    match sv {
        ScalarValue::Null => Value::Null,
        ScalarValue::Boolean(Some(b)) => Value::Bool(b),
        ScalarValue::Int64(Some(i)) => Value::Int(i),
        ScalarValue::Int32(Some(i)) => Value::Int(i64::from(i)),
        ScalarValue::UInt64(Some(u)) => i64::try_from(u).map(Value::Int).unwrap_or(Value::Null),
        ScalarValue::Float64(Some(f)) => Value::Float(f),
        ScalarValue::Float32(Some(f)) => Value::Float(f64::from(f)),
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Value::String(s),
        ScalarValue::Binary(Some(b)) | ScalarValue::LargeBinary(Some(b)) => Value::Bytes(b),
        _ => Value::Null,
    }
}

/// Project the algorithm's `AlgoResultRow`s onto the plugin's declared
/// Arrow schema. Mirrors `procedure_call.rs::build_algo_batch` but
/// operates on the plugin's `signature.yields` (Arrow `Field`s) directly
/// rather than the legacy yield-name-and-alias pairs.
fn build_algo_record_batch(
    rows: &[AlgoResultRow],
    algo_yields: &[(&'static str, ValueType)],
    plugin_yields: &[Field],
) -> Result<RecordBatch, datafusion::error::DataFusionError> {
    let out_schema = Arc::new(Schema::new(plugin_yields.to_vec()));
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(out_schema));
    }

    let num_rows = rows.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(plugin_yields.len());

    for (idx, field) in plugin_yields.iter().enumerate() {
        // The plugin schema is built 1:1 from the algo schema, so column
        // `idx` corresponds to `algo_yields[idx]`. Defensive: fall back
        // to a name lookup if the orders ever drift.
        let algo_idx = if idx < algo_yields.len() && algo_yields[idx].0 == field.name() {
            idx
        } else {
            algo_yields
                .iter()
                .position(|(n, _)| *n == field.name())
                .unwrap_or(usize::MAX)
        };

        // A list, map or path yield is a `LargeBinary` CypherValue column and
        // takes the value itself; `json_to_value` would flatten it to text.
        let structured = matches!(field.data_type(), DataType::LargeBinary);
        let uni_values: Vec<Value> = rows
            .iter()
            .map(|row| {
                if algo_idx == usize::MAX || algo_idx >= row.values.len() {
                    Value::Null
                } else if structured {
                    Value::from(row.values[algo_idx].clone())
                } else {
                    json_to_value(&row.values[algo_idx])
                }
            })
            .collect();

        let values_iter = uni_values.iter().map(Some);
        columns.push(build_typed_column(
            "uni.algo",
            field.name(),
            values_iter,
            num_rows,
            field.data_type(),
        )?);
    }

    RecordBatch::try_new(out_schema, columns).map_err(crate::query::df_graph::common::arrow_err)
}

/// The declared type of an algorithm argument of type `vt`.
///
/// A scalar argument declares its Arrow type, so the plugin-boundary contract
/// converts it (an integer passed for a float widens, 2.5 for an integer is a
/// `TypeError`). A list, map, node, relationship, path or untyped argument is
/// a dynamic value (`CypherValue`): callers pass label lists, configuration
/// maps and node ids there, which a `Utf8` declaration would refuse.
fn algo_arg_type(vt: &ValueType) -> ArgType {
    match vt {
        ValueType::Int | ValueType::Float | ValueType::String | ValueType::Bool => {
            ArgType::Primitive(value_type_to_arrow(vt))
        }
        ValueType::List
        | ValueType::Map
        | ValueType::Node
        | ValueType::Relationship
        | ValueType::Path
        | ValueType::Any => ArgType::CypherValue,
    }
}

/// What the algorithm argument `name` names in the catalog.
///
/// Every algorithm uses these names; `algorithm_arguments_that_name_labels`
/// fails for one that spells them otherwise.
fn algo_arg_names(name: &str) -> ArgNames {
    match name {
        "nodeLabels" => ArgNames::Labels,
        "relationshipTypes" | "edgeTypes" | "edgeType" => ArgNames::EdgeTypes,
        _ => ArgNames::Nothing,
    }
}

/// Build a `uni-plugin` `ProcedureSignature` from an algorithm's
/// `uni-algo` signature. The args list combines required + optional.
fn build_plugin_signature(
    proc: &dyn AlgoProcedure,
) -> (ProcedureSignature, Vec<(&'static str, ValueType)>) {
    let algo_sig = proc.signature();

    let mut args: Vec<NamedArgType> =
        Vec::with_capacity(algo_sig.args.len() + algo_sig.optional_args.len());
    for (name, vt) in &algo_sig.args {
        args.push(naming_arg(
            name,
            algo_arg_type(vt),
            algo_arg_names(name),
            "",
        ));
    }
    for (name, vt, default) in &algo_sig.optional_args {
        args.push(NamedArgType {
            name: smol_str::SmolStr::new(*name),
            names: algo_arg_names(name),
            ty: algo_arg_type(vt),
            default: serde_json_to_scalar(default, vt),
            doc: String::new(),
        });
    }

    let yields: Vec<Field> = algo_sig
        .yields
        .iter()
        .map(|(name, vt)| algo_yield_field(name, vt))
        .collect();

    let plugin_sig = ProcedureSignature {
        args,
        yields,
        // Whatever its label and edge-type arguments do not narrow.
        reads: GraphReads::Everything,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        retry_contract: None,
        batch_input: None,
        docs: format!("uni.{} (algorithm adapter)", proc.name()),
    };
    (plugin_sig, algo_sig.yields)
}

/// Best-effort conversion of an algo optional-arg default to a
/// DataFusion `ScalarValue`. Returns `None` if the shape doesn't map
/// cleanly; callers requesting the optional arg without supplying it
/// will then see `Null` and the algo's own `validate_args` re-applies
/// the default from `signature().optional_args`.
fn serde_json_to_scalar(v: &serde_json::Value, vt: &ValueType) -> Option<ScalarValue> {
    match (v, vt) {
        (serde_json::Value::Null, _) => Some(ScalarValue::Null),
        (serde_json::Value::Bool(b), _) => Some(ScalarValue::Boolean(Some(*b))),
        (serde_json::Value::Number(n), ValueType::Int) => {
            n.as_i64().map(|i| ScalarValue::Int64(Some(i)))
        }
        (serde_json::Value::Number(n), _) => n.as_f64().map(|f| ScalarValue::Float64(Some(f))),
        (serde_json::Value::String(s), _) => Some(ScalarValue::Utf8(Some(s.clone()))),
        _ => None,
    }
}

/// Run a registered [`AlgorithmProvider`] and return its result stream.
///
/// Builds an [`AlgorithmHostBridge`] carrying the algorithm's storage, L0
/// snapshot, and the owning plugin's effective capabilities, then invokes
/// `provider.run`. The returned `SendableRecordBatchStream` is `'static`
/// (the provider extracts owned handles from the host before returning),
/// so the transient bridge dropped here does not invalidate it.
///
/// Shared by both CALL dispatch paths (the planned df_graph path and the
/// simple executor fallback), each of which adapts the stream to its own
/// output shape.
///
/// # Errors
///
/// Returns [`FnError`] if the provider cannot start — including when the
/// owning plugin lacks the `HostQuery` capability the bridge's
/// `project` gate requires.
/// Resolves a Cypher/Named `graphRef` for a guest GraphCompute algorithm by
/// reusing the native `uni.algo.*` projection machinery (issue #151 P3). It is
/// injected into the `AlgorithmHostBridge`, which cannot reach query execution
/// or the projection store across the `uni-query → uni-plugin-builtin` edge.
struct GuestGraphResolver {
    host: QueryProcedureHost,
}

impl uni_plugin_builtin::algorithms::bridge::GraphProjectionResolver for GuestGraphResolver {
    fn resolve(
        &self,
        graph_ref: serde_json::Value,
    ) -> futures::future::BoxFuture<
        'static,
        Result<Arc<uni_algo::algo::projection::GraphProjection>, FnError>,
    > {
        let host = self.host.clone();
        Box::pin(async move {
            // The guest's trailing config object carries its own options
            // beside the graphRef keys; the guest signature checks those.
            match parse_embedded_graph_ref("graphRef", &graph_ref)
                .map_err(|e| FnError::new(0x820, format!("graphRef parse: {e}")).with_cause(e))?
            {
                ProjectionInput::Cypher {
                    node_query,
                    edge_query,
                    weight_column,
                    include_reverse,
                } => {
                    let params = uni_common::Params::new();
                    let node_rows = host
                        .execute_caller_query(&node_query, &params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::fn_error_with(
                                0x803,
                                format!("Cypher node query: {e}"),
                                e,
                            )
                        })?;
                    let edge_rows = host
                        .execute_caller_query(&edge_query, &params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::fn_error_with(
                                0x803,
                                format!("Cypher edge query: {e}"),
                                e,
                            )
                        })?;
                    let projection = uni_algo::algo::projection::GraphProjection::from_rows(
                        &node_rows,
                        &edge_rows,
                        weight_column.as_deref(),
                        include_reverse.unwrap_or(true),
                    )
                    .map_err(|e| {
                        crate::typed_error::fn_error_with(
                            0x803,
                            format!("Cypher projection schema: {e}"),
                            e,
                        )
                    })?;
                    Ok(Arc::new(projection))
                }
                ProjectionInput::Named { name } => {
                    let entry = host
                        .stored_projection("graphRef", &name)
                        .map_err(|e| {
                            crate::typed_error::fn_error_with(
                                0x803,
                                format!("named projection `{name}`: {e}"),
                                e,
                            )
                        })?
                        .ok_or_else(|| {
                            FnError::new(0x803, format!("named projection `{name}` not found"))
                        })?;
                    Ok(entry.projection)
                }
                ProjectionInput::Native { .. } => Err(FnError::new(
                    0x820,
                    "Native graphRef is handled by the spec scan, not the guest resolver",
                )),
            }
        })
    }
}

/// Build a resolver for guest Cypher/Named projections from a query host.
pub(crate) fn guest_graph_resolver(
    host: QueryProcedureHost,
) -> Arc<dyn uni_plugin_builtin::algorithms::bridge::GraphProjectionResolver> {
    Arc::new(GuestGraphResolver { host })
}

/// If the trailing config object is a Cypher/Named `graphRef` (bearing
/// `nodeQuery`/`edgeQuery`/`name`) rather than a Native scoping object, extract
/// it so the bridge resolves it through the injected resolver (issue #151 P3).
fn extract_query_graph_ref(config_json: &str) -> Option<serde_json::Value> {
    let args: Vec<serde_json::Value> = serde_json::from_str(config_json).ok()?;
    let obj = args.last()?.as_object()?;
    uni_plugin::traits::algorithm::GraphProjectionSpec::is_query_graph_ref(obj)
        .then(|| args.last().cloned())
        .flatten()
}

/// Whether any **named scope** on the trailing config object is Cypher/Named.
///
/// The primary projection and each scope choose their mode independently, so a
/// Native primary with a Cypher scope still needs the resolver installed. Without
/// this check that scope would fall through to a Native storage scan of an empty
/// spec and silently project the wrong graph — the drift the shared
/// `is_query_graph_ref` predicate exists to prevent.
fn has_query_scope(config_json: &str) -> bool {
    let Ok(args) = serde_json::from_str::<Vec<serde_json::Value>>(config_json) else {
        return false;
    };
    args.last()
        .and_then(serde_json::Value::as_object)
        .and_then(|o| o.get("scopes"))
        .and_then(serde_json::Value::as_object)
        .is_some_and(|scopes| {
            scopes
                .values()
                .filter_map(serde_json::Value::as_object)
                .any(uni_plugin::traits::algorithm::GraphProjectionSpec::is_query_graph_ref)
        })
}

pub(crate) fn run_algorithm_provider(
    entry: &uni_plugin::registry::AlgorithmEntry,
    storage: Arc<uni_store::storage::manager::StorageManager>,
    l0_manager: Option<Arc<uni_store::runtime::L0Manager>>,
    property_manager: Arc<uni_store::runtime::property_manager::PropertyManager>,
    config_json: &str,
    resolver: Option<Arc<dyn uni_plugin_builtin::algorithms::bridge::GraphProjectionResolver>>,
) -> Result<SendableRecordBatchStream, FnError> {
    use uni_plugin::traits::algorithm::AlgorithmContext;

    let mut bridge = uni_plugin_builtin::algorithms::bridge::host_bridge_from_storage(
        storage,
        l0_manager,
        entry.effective_caps.clone(),
    )
    .with_property_manager(Some(property_manager));
    // Cypher/Named graphRef (issue #151 P3): route projection through the
    // injected resolver instead of the Native storage scan. If no resolver is
    // available on this execution path, fail clearly rather than silently
    // projecting the whole graph.
    let primary_ref = extract_query_graph_ref(config_json);
    if primary_ref.is_some() || has_query_scope(config_json) {
        let resolver = resolver.ok_or_else(|| {
            FnError::new(
                0x820,
                "Cypher/Named graph projection is not available on this execution path",
            )
        })?;
        // A Cypher *scope* under a Native primary installs the resolver without a
        // primary ref, so the primary still takes the storage-scan path.
        bridge = match primary_ref {
            Some(graph_ref) => bridge.with_graph_resolver(resolver, graph_ref),
            None => bridge.with_resolver(resolver),
        };
    }
    // Host-side arg validation/coercion (proposal §4.6 / D7): a provider that
    // declares typed `args` gets arity + type checking and default-filling here,
    // before it runs; providers on the legacy untyped contract (empty `args`)
    // see `config_json` pass through unchanged.
    let coerced = entry.provider.signature().coerce_config_json(config_json)?;
    let ctx = AlgorithmContext::new(&coerced).with_host(&bridge);
    entry.provider.run(ctx)
}

/// Register every `uni.algo.*` adapter from `algo_registry` into `r`.
///
/// One `ProcedurePlugin` registration per entry; the adapter retains an
/// `Arc` to the algorithm so the registry itself can be dropped after
/// registration without invalidating the plugins.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if a qname is already
/// taken in the underlying plugin registry.
pub fn register_into(
    r: &mut PluginRegistrar<'_>,
    algo_registry: &Arc<AlgorithmRegistry>,
) -> Result<(), PluginError> {
    for name in algo_registry.list() {
        let Some(proc) = algo_registry.get(name) else {
            continue;
        };
        let (signature, algo_yields) = build_plugin_signature(&*proc);
        let suffix = name.strip_prefix("uni.").unwrap_or(name).to_owned();
        let adapter = Arc::new(AlgorithmProcedureAdapter {
            proc,
            signature: signature.clone(),
            algo_yields,
        });
        r.procedure(QName::new("uni", suffix), signature, adapter)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn proc(name: &str) -> Arc<dyn AlgoProcedure> {
        AlgorithmRegistry::new()
            .get(name)
            .unwrap_or_else(|| panic!("{name} is registered"))
    }

    fn config(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().cloned().expect("a map")
    }

    const NO_WEIGHT: GraphSource<'static> = GraphSource::Native {
        weight_property: None,
    };

    /// Every algorithm argument that names a label or edge type says so, so a
    /// policy is asked about it.
    #[test]
    fn algorithm_arguments_that_name_labels_say_so() {
        let registry = AlgorithmRegistry::new();
        for name in registry.list() {
            let (signature, _) = build_plugin_signature(registry.get(name).unwrap().as_ref());
            assert_eq!(signature.reads, GraphReads::Everything, "{name}");
            for arg in &signature.args {
                let spelled = arg.name.to_lowercase();
                if spelled.contains("label") || spelled.contains("type") {
                    assert_ne!(arg.names, ArgNames::Nothing, "{name}: `{}`", arg.name);
                }
            }
        }
    }

    #[test]
    fn build_arg_vec_refuses_unknown_key() {
        let p = proc("uni.algo.pageRank");
        let err = build_arg_vec(
            "uni.algo.pageRank",
            p.as_ref(),
            vec![],
            vec![],
            &config(json!({ "dampingFactr": 0.5 })),
            &NO_WEIGHT,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.starts_with("InvalidOption: uni.algo.pageRank: unknown option 'dampingFactr'"),
            "{msg}"
        );
        assert!(
            msg.contains("accepted: dampingFactor, maxIterations, tolerance"),
            "{msg}"
        );
    }

    #[test]
    fn build_arg_vec_fills_defaults_and_reads_required_args() {
        let p = proc("uni.algo.maxFlow");
        let args = build_arg_vec(
            "uni.algo.maxFlow",
            p.as_ref(),
            vec!["N".into()],
            vec!["E".into()],
            &config(json!({ "sourceNode": 1, "sinkNode": 2 })),
            &GraphSource::Native {
                weight_property: Some("cap"),
            },
        )
        .unwrap();
        assert_eq!(
            args,
            vec![json!(["N"]), json!(["E"]), json!(1), json!(2), json!("cap")]
        );

        let p = proc("uni.algo.pageRank");
        let args = build_arg_vec(
            "uni.algo.pageRank",
            p.as_ref(),
            vec![],
            vec![],
            &config(json!({ "tolerance": 0.5 })),
            &NO_WEIGHT,
        )
        .unwrap();
        assert_eq!(args[2..], [json!(0.85), json!(20), json!(0.5)]);
    }

    #[test]
    fn build_arg_vec_refuses_mistyped_values_and_write_keys() {
        let p = proc("uni.algo.pageRank");
        let msg = build_arg_vec(
            "uni.algo.pageRank",
            p.as_ref(),
            vec![],
            vec![],
            &config(json!({ "maxIterations": 2.5 })),
            &NO_WEIGHT,
        )
        .unwrap_err()
        .to_string();
        assert!(msg.contains("option 'maxIterations' must be"), "{msg}");

        let p = proc("uni.algo.labelPropagation");
        let msg = build_arg_vec(
            "uni.algo.labelPropagation",
            p.as_ref(),
            vec![],
            vec![],
            &config(json!({ "write": false })),
            &NO_WEIGHT,
        )
        .unwrap_err()
        .to_string();
        assert!(msg.contains("option 'write' is not supported"), "{msg}");
        assert!(msg.contains("read-only"), "{msg}");
    }

    #[test]
    fn graph_ref_weight_is_routed_or_refused() {
        let louvain = proc("uni.algo.louvain");
        for source in [
            GraphSource::Native {
                weight_property: Some("w"),
            },
            GraphSource::Cypher {
                weight_column: Some("w"),
            },
        ] {
            let msg = build_arg_vec(
                "uni.algo.louvain",
                louvain.as_ref(),
                vec![],
                vec![],
                &config(json!({})),
                &source,
            )
            .unwrap_err()
            .to_string();
            assert!(msg.contains("reads no edge weights"), "{msg}");
        }
        let apsp = proc("uni.algo.allPairsShortestPath");
        let msg = build_arg_vec(
            "uni.algo.allPairsShortestPath",
            apsp.as_ref(),
            vec![],
            vec![],
            &config(json!({ "weightProperty": "cap" })),
            &GraphSource::Native {
                weight_property: Some("w"),
            },
        )
        .unwrap_err()
        .to_string();
        assert!(
            msg.contains("disagrees with the graphRef's weightProperty"),
            "{msg}"
        );
    }

    #[test]
    fn include_reverse_must_match_the_algorithm() {
        let pagerank = proc("uni.algo.pageRank");
        let args = vec![json!([]), json!([]), json!(0.85), json!(20), json!(1e-6)];
        assert!(
            check_include_reverse("uni.algo.pageRank", pagerank.as_ref(), Some(false), &args)
                .is_err()
        );
        assert!(
            check_include_reverse("uni.algo.pageRank", pagerank.as_ref(), Some(true), &args)
                .unwrap()
        );
        assert!(
            check_include_reverse("uni.algo.pageRank", pagerank.as_ref(), None, &args).unwrap()
        );
        let degree = proc("uni.algo.degreeCentrality");
        let incoming = vec![json!([]), json!([]), json!("INCOMING")];
        let outgoing = vec![json!([]), json!([]), json!("OUTGOING")];
        assert!(check_include_reverse("d", degree.as_ref(), Some(true), &incoming).unwrap());
        let msg = check_include_reverse("d", degree.as_ref(), Some(true), &outgoing)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("direction"), "{msg}");
    }
}
