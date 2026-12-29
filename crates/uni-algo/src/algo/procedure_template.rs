// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Template for graph algorithm procedures to reduce boilerplate.

use crate::algo::ProjectionBuilder;
use crate::algo::algorithms::{Algorithm, NegativeCycleError};
use crate::algo::notices::Notices;
use crate::algo::procedures::{
    AlgoContext, AlgoProcedure, AlgoResultRow, ProcedureSignature, ValueType,
};
use anyhow::{Result, anyhow};
use futures::stream::{self, BoxStream, StreamExt};
use serde_json::Value;
use std::marker::PhantomData;
use uni_common::core::id::Vid;
use uni_common::options::{OptionError, OptionErrorKind};

/// Parse a procedure argument as a `Vid`.
///
/// Accepts JSON numbers (preferred) or string-encoded unsigned integers
/// (the form `ProjectionBuilder` emits when terminal IDs round-trip
/// through Cypher parameter binding).
///
/// # Errors
///
/// Returns an error if `value` is not a `u64` or a string that parses as
/// one. The previous `unwrap_or(0)` form silently routed invalid input to
/// vertex `0`, masking caller mistakes as "no path" results.
pub fn parse_vid_arg(value: &Value, name: &str) -> Result<Vid> {
    let raw = match value {
        Value::Number(n) => n
            .as_u64()
            .ok_or_else(|| anyhow!("`{name}` must be a non-negative integer"))?,
        Value::String(s) => parse_vid_string(s)
            .ok_or_else(|| anyhow!("`{name}` string must parse as a u64, got {s:?}"))?,
        other => {
            return Err(anyhow!(
                "`{name}` must be an integer (or integer-string); got {other:?}"
            ));
        }
    };
    Ok(Vid::from(raw))
}

/// Parse a string-encoded VID, accepting both the plain `u64` form and the
/// legacy `"label:offset"` form (combined as `label << 48 | offset`) that
/// older callers round-trip through Cypher parameter binding.
fn parse_vid_string(s: &str) -> Option<u64> {
    if let Ok(id) = s.parse::<u64>() {
        return Some(id);
    }
    // Legacy "label:offset" — combine for backward compatibility.
    let (label, offset) = s.split_once(':')?;
    let label = label.parse::<u16>().ok()?;
    let offset = offset.parse::<u64>().ok()?;
    Some((label as u64) << 48 | offset)
}

/// Extract a required `f64` argument by index.
///
/// Arguments are validated against the procedure signature upstream, so a
/// failure here indicates an internal contract violation rather than user
/// error; surfacing it as an `Err` is strictly safer than the previous
/// `unwrap()`, which would panic the executor.
pub fn arg_f64(args: &[Value], i: usize, name: &str) -> Result<f64> {
    args.get(i)
        .and_then(Value::as_f64)
        .ok_or_else(|| anyhow!("`{name}` must be a number"))
}

/// Extract a required `f64` argument that must be in a range; see [`arg_f64`].
///
/// `range` says in words what `accepts` asks for ("between 0 and 1").
///
/// # Errors
///
/// As [`arg_f64`]. A number that `accepts` refuses is reported with the
/// `InvalidOption:` tag, so the API reports `UniError::InvalidArgument`.
pub(crate) fn arg_f64_where(
    args: &[Value],
    i: usize,
    procedure: &str,
    name: &str,
    range: &str,
    accepts: impl Fn(f64) -> bool,
) -> Result<f64> {
    let value = arg_f64(args, i, name)?;
    if accepts(value) {
        return Ok(value);
    }
    Err(OptionError::new(
        procedure,
        Some(name),
        OptionErrorKind::OutOfRange,
        format!("option '{name}' must be {range}, got {value}"),
    )
    .into())
}

/// Extract a required `u64` argument by index. See [`arg_f64`] for the
/// rationale behind returning `Err` instead of panicking.
pub fn arg_u64(args: &[Value], i: usize, name: &str) -> Result<u64> {
    args.get(i)
        .and_then(Value::as_u64)
        .ok_or_else(|| anyhow!("`{name}` must be a non-negative integer"))
}

/// Read an optional non-negative integer argument; `null` (or an absent
/// slot) is `None`, the argument's documented "unset" meaning.
///
/// `procedure` and `name` name the option in the refusal, which carries the
/// `InvalidOption:` tag so the API reports `UniError::InvalidArgument`.
///
/// # Errors
///
/// Refuses a negative integer, a float (even `2.0`) and any other type.
/// `as_u64().unwrap_or(default)` used to turn each of those into the default.
pub fn opt_u64(args: &[Value], i: usize, procedure: &str, name: &str) -> Result<Option<u64>> {
    match args.get(i) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) if n.as_u64().is_some() => Ok(n.as_u64()),
        Some(other) => {
            let (kind, got) = match other {
                Value::Number(n) if n.is_i64() => (OptionErrorKind::OutOfRange, n.to_string()),
                Value::Number(n) => (OptionErrorKind::WrongType, format!("the float {n}")),
                Value::String(s) => (OptionErrorKind::WrongType, format!("the string {s:?}")),
                Value::Bool(b) => (OptionErrorKind::WrongType, format!("the boolean {b}")),
                Value::Array(_) => (OptionErrorKind::WrongType, "a list".to_owned()),
                _ => (OptionErrorKind::WrongType, "a map".to_owned()),
            };
            Err(OptionError::new(
                procedure,
                Some(name),
                kind,
                format!("option '{name}' must be a non-negative integer, got {got}"),
            )
            .into())
        }
    }
}

/// Read a required non-negative integer argument (see [`opt_u64`]).
///
/// # Errors
///
/// As [`opt_u64`], and refuses `null` or a missing slot.
pub fn req_u64(args: &[Value], i: usize, procedure: &str, name: &str) -> Result<u64> {
    opt_u64(args, i, procedure, name)?.ok_or_else(|| {
        OptionError::new(
            procedure,
            Some(name),
            OptionErrorKind::Missing,
            format!("option '{name}' is required"),
        )
        .into()
    })
}

/// Extract a required `bool` argument by index. See [`arg_f64`] for the
/// rationale behind returning `Err` instead of panicking.
pub fn arg_bool(args: &[Value], i: usize, name: &str) -> Result<bool> {
    args.get(i)
        .and_then(Value::as_bool)
        .ok_or_else(|| anyhow!("`{name}` must be a boolean"))
}

/// Extract a required string argument by index. See [`arg_f64`] for the
/// rationale behind returning `Err` instead of panicking.
pub fn arg_str<'a>(args: &'a [Value], i: usize, name: &str) -> Result<&'a str> {
    args.get(i)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("`{name}` must be a string"))
}

/// Extract a required array argument as a `Vec<String>` by index. See
/// [`arg_f64`] for the rationale behind returning `Err` instead of
/// panicking on a malformed argument.
pub fn arg_string_list(args: &[Value], i: usize, name: &str) -> Result<Vec<String>> {
    args.get(i)
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("`{name}` must be an array"))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .ok_or_else(|| anyhow!("`{name}` entries must be strings"))
        })
        .collect()
}

/// Wrap an error as a single-item failing result stream.
///
/// Used by native-terminal procedures to short-circuit argument parsing
/// without duplicating the `stream::once(async { Err(e) }).boxed()` dance.
pub fn err_stream(e: anyhow::Error) -> BoxStream<'static, Result<AlgoResultRow>> {
    stream::once(async move { Err(e) }).boxed()
}

/// Build the standard two-column `(nodeId, value)` result rows every
/// per-vertex algorithm adapter emits from its `map_result`.
pub(crate) fn vid_pair_rows<T: serde::Serialize>(
    pairs: impl IntoIterator<Item = (Vid, T)>,
) -> Vec<AlgoResultRow> {
    pairs
        .into_iter()
        .map(|(vid, value)| AlgoResultRow {
            values: vec![serde_json::json!(vid.as_u64()), serde_json::json!(value)],
        })
        .collect()
}

/// The refusal of a negative edge weight, naming the option that chose it.
///
/// Carries the `InvalidOption:` tag, so the API reports
/// `UniError::InvalidArgument`.
pub(crate) fn negative_weight<A: GraphAlgoAdapter>(e: &impl std::fmt::Display) -> anyhow::Error {
    let key = weight_option::<A>();
    let advice = if A::READS_DISTANCES {
        "; uni.algo.bellmanFord computes shortest paths over negative weights"
    } else {
        ""
    };
    OptionError::new(
        A::NAME,
        Some(key),
        OptionErrorKind::OutOfRange,
        format!("option '{key}' must name a property that is never negative, but {e}{advice}"),
    )
    .into()
}

/// The refusal of a graph with a negative cycle; see [`negative_weight`].
pub(crate) fn negative_cycle<A: GraphAlgoAdapter>(e: &NegativeCycleError) -> anyhow::Error {
    let key = weight_option::<A>();
    OptionError::new(
        A::NAME,
        Some(key),
        OptionErrorKind::Invalid,
        format!("option '{key}' gives edge weights with no answer: {e}"),
    )
    .into()
}

/// The name of the option that chose the edge weights.
fn weight_option<A: GraphAlgoAdapter>() -> &'static str {
    let args = A::specific_args();
    A::weight_arg_index()
        .and_then(|i| args.get(i))
        .map_or("weightProperty", |(name, _, _)| *name)
}

/// Adapter trait for specific graph algorithms.
pub trait GraphAlgoAdapter: Send + Sync + 'static {
    /// Name of the procedure (e.g., "algo.pageRank").
    const NAME: &'static str;

    /// Whether edge weights are distances, so that `bellmanFord` is the
    /// alternative to name when a negative one is refused.
    const READS_DISTANCES: bool = false;

    /// The underlying algorithm.
    type Algo: Algorithm;

    /// Define algorithm-specific arguments (after nodeLabels and relationshipTypes).
    /// Returns: (name, type, default_value_if_optional)
    /// If default_value is None, it's required.
    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)>;

    /// Define output columns.
    fn yields() -> Vec<(&'static str, ValueType)>;

    /// Convert parsed specific arguments to Algorithm Config.
    /// `args` contains only the algorithm-specific arguments.
    ///
    /// # Errors
    ///
    /// Returns an error when a required argument is missing, of the wrong
    /// type, or otherwise invalid (e.g. a vertex ID that fails to parse).
    /// Previously this method was infallible and adapters silently
    /// substituted `Vid::from(0)` for bad input — see `parse_vid_arg`.
    fn to_config(args: Vec<Value>) -> Result<<Self::Algo as Algorithm>::Config>;

    /// Convert algorithm result to output rows.
    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>>;

    /// Whether the projection should build reverse (in-neighbor) edges.
    fn include_reverse() -> bool {
        true
    }

    /// Whether the projection must carry reverse edges for these
    /// algorithm-specific arguments. Defaults to [`Self::include_reverse`];
    /// override when an argument decides it (`degreeCentrality`'s
    /// `direction`). See [`AlgoProcedure::reverse_adjacency`].
    fn reverse_adjacency(_args: &[Value]) -> bool {
        Self::include_reverse()
    }

    /// Config keys refused with a dedicated reason. See
    /// [`AlgoProcedure::refused_keys`].
    fn refused_keys() -> &'static [(&'static str, &'static str)] {
        &[]
    }

    /// Index into the specific-args slice (`args[i]`) of an optional
    /// string-valued edge-weight property. When `Some(i)` and that arg
    /// is a string, the projection is built with that weight property.
    ///
    /// This covers the common "one weight-property arg" case so most
    /// adapters need not override [`Self::customize_projection`].
    fn weight_arg_index() -> Option<usize> {
        None
    }

    /// Customize the projection (edge weights, reverse edges, …).
    ///
    /// The default applies [`Self::weight_arg_index`] (if any) then toggles
    /// reverse edges per [`Self::reverse_adjacency`]. Override only for
    /// non-standard knobs.
    fn customize_projection(builder: ProjectionBuilder, args: &[Value]) -> ProjectionBuilder {
        let weight_prop = Self::weight_arg_index()
            .and_then(|i| args.get(i))
            .and_then(Value::as_str);
        let builder = match weight_prop {
            Some(prop) => builder.weight_property(prop),
            None => builder,
        };
        builder.include_reverse(Self::reverse_adjacency(args))
    }
}

/// Runs `algorithm` on the blocking pool.
///
/// What the algorithm has to say about its answer is lost; a caller that can
/// pass it on uses [`run_blocking_with_notices`].
///
/// # Errors
///
/// Why the statement had to stop, or that the algorithm panicked.
pub async fn run_blocking<A: Algorithm>(
    projection: crate::algo::GraphProjection,
    config: A::Config,
) -> Result<A::Result> {
    run_blocking_with_notices::<A>(projection, config, &Notices::default()).await
}

/// Runs `algorithm` on the blocking pool and collects what it has to say about
/// its answer in `notices`.
///
/// Every algorithm behind a procedure starts here, so this is where a
/// statement's deadline and cancellation reach one.
///
/// # Errors
///
/// As [`run_blocking`].
pub async fn run_blocking_with_notices<A: Algorithm>(
    projection: crate::algo::GraphProjection,
    config: A::Config,
    notices: &Notices,
) -> Result<A::Result> {
    let limits = uni_common::statement_limits::current();
    let notices = notices.clone();
    let work =
        move || notices.collect(|| crate::algo::interrupt::run(|| A::run(&projection, config)));
    let result = tokio::task::spawn_blocking(move || match limits {
        Some(limits) => limits.enter(work),
        None => work(),
    });
    Ok(result.await??)
}

/// Generic implementation of `AlgoProcedure` for any `GraphAlgoAdapter`.
pub struct GenericAlgoProcedure<A: GraphAlgoAdapter> {
    _marker: PhantomData<A>,
}

impl<A: GraphAlgoAdapter> GenericAlgoProcedure<A> {
    pub fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<A: GraphAlgoAdapter> Default for GenericAlgoProcedure<A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A: GraphAlgoAdapter> AlgoProcedure for GenericAlgoProcedure<A>
where
    <A::Algo as Algorithm>::Result: Send + 'static,
{
    fn name(&self) -> &str {
        A::NAME
    }

    fn signature(&self) -> ProcedureSignature {
        let mut args = vec![
            ("nodeLabels", ValueType::List),
            ("relationshipTypes", ValueType::List),
        ];
        let mut optional_args = Vec::new();

        for (name, ty, default) in A::specific_args() {
            if let Some(def) = default {
                optional_args.push((name, ty, def));
            } else {
                args.push((name, ty));
            }
        }

        ProcedureSignature {
            args,
            optional_args,
            yields: A::yields(),
        }
    }

    fn execute_with_projection(
        &self,
        ctx: AlgoContext,
        args: Vec<Value>,
        projection: crate::algo::GraphProjection,
    ) -> BoxStream<'static, Result<AlgoResultRow>> {
        self.execute_with_notices(ctx, args, Some(projection), &Notices::default())
    }

    fn execute_with_notices(
        &self,
        ctx: AlgoContext,
        args: Vec<Value>,
        projection: Option<crate::algo::GraphProjection>,
        notices: &Notices,
    ) -> BoxStream<'static, Result<AlgoResultRow>> {
        let Some(projection) = projection else {
            return self.execute_with_native_terminals(ctx, args);
        };
        // V2 entry point — `args[0]` and `args[1]` are placeholder
        // empty arrays; the projection is supplied directly. Specific
        // algorithm args start at position 2.
        let signature = self.signature();
        let args = match signature.validate_args(self.name(), args) {
            Ok(a) => a,
            Err(e) => return stream::once(async { Err(e) }).boxed(),
        };
        let specific_args = args[2..].to_vec();
        let notices = notices.clone();
        let stream = async_stream::try_stream! {
            let config = A::to_config(specific_args)?;
            let result =
                run_blocking_with_notices::<A::Algo>(projection, config, &notices).await?;
            let rows = A::map_result(result)?;
            for row in rows {
                yield row;
            }
        };
        Box::pin(stream)
    }

    fn customize_projection(
        &self,
        builder: ProjectionBuilder,
        args: &[Value],
    ) -> ProjectionBuilder {
        // Delegate to the adapter's hook so per-algorithm projection
        // tweaks (edge weights, reverse-edge toggle) still apply when
        // the V2 dispatcher builds the projection from
        // `(nodeLabels, edgeTypes, …)`-shaped Direct args.
        A::customize_projection(builder, args)
    }

    fn reverse_adjacency(&self, specific_args: &[Value]) -> bool {
        A::reverse_adjacency(specific_args)
    }

    fn weight_arg(&self) -> Option<&'static str> {
        let i = A::weight_arg_index()?;
        A::specific_args().get(i).map(|(name, _, _)| *name)
    }

    fn refused_keys(&self) -> &'static [(&'static str, &'static str)] {
        A::refused_keys()
    }
}

/// Build a [`crate::algo::GraphProjection`] from the legacy
/// `(nodeLabels, edgeTypes, …)` argument shape. Used by both the
/// V2 dispatcher in `uni-query` and the `AlgorithmProvider` bridge in
/// `uni-plugin-builtin` when an [`AlgoProcedure`] does not opt into
/// [`AlgoProcedure::wants_native_terminals`].
///
/// `args[0]` must be an array of label names and `args[1]` an array
/// of edge-type names. Specific algorithm args at position 2.. are
/// passed to [`AlgoProcedure::customize_projection`] so per-algorithm
/// projection knobs (weights, include-reverse, …) apply.
///
/// # Errors
///
/// Returns an `anyhow::Error` if `args[0]` / `args[1]` are not arrays,
/// reference labels / edge types not in the schema, or projection
/// construction fails.
pub async fn build_projection_from_direct_args(
    proc: &dyn AlgoProcedure,
    ctx: &AlgoContext,
    args: &[Value],
) -> Result<crate::algo::GraphProjection> {
    let node_labels = arg_string_list(args, 0, "args[0] (node-label names)")?;
    let edge_types = arg_string_list(args, 1, "args[1] (edge-type names)")?;

    let schema = ctx.storage.schema_manager().schema();
    for label in &node_labels {
        if schema.resolve_label(label).is_none() {
            return Err(anyhow!(
                "Label '{label}' not found{}",
                schema.label_hint(label)
            ));
        }
    }
    for etype in &edge_types {
        if schema.resolve_edge_type(etype).is_none() {
            return Err(anyhow!(
                "Edge type '{etype}' not found{}",
                schema.edge_type_hint(etype)
            ));
        }
    }

    let builder = ProjectionBuilder::new(ctx.storage.clone())
        .l0_manager(ctx.l0_manager.clone())
        .property_manager(ctx.property_manager.clone())
        .node_labels(&node_labels.iter().map(String::as_str).collect::<Vec<_>>())
        .edge_types(&edge_types.iter().map(String::as_str).collect::<Vec<_>>());

    let specific_args = &args[2..];
    let builder = proc.customize_projection(builder, specific_args);
    builder.build().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_vid_arg_accepts_number() {
        let vid = parse_vid_arg(&json!(42_u64), "node").expect("number must parse");
        assert_eq!(vid.as_u64(), 42);
    }

    #[test]
    fn parse_vid_arg_accepts_numeric_string() {
        // Some callers round-trip terminals through Cypher parameter binding,
        // which can stringify u64 values; that path must still work.
        let vid = parse_vid_arg(&json!("17"), "node").expect("numeric string must parse");
        assert_eq!(vid.as_u64(), 17);
    }

    #[test]
    fn parse_vid_arg_rejects_non_numeric_string() {
        // Regression: previously `unwrap_or(0)` would route a typo like
        // "noad" to vertex 0; we now surface a clear error to the caller.
        let err = parse_vid_arg(&json!("abc"), "source").unwrap_err();
        assert!(
            err.to_string().contains("`source`"),
            "error should name the arg: {err}"
        );
    }

    #[test]
    fn parse_vid_arg_rejects_negative_number() {
        // Negative ints cannot be a Vid (u64). Previously `as_u64()` would
        // return None and the `unwrap_or(0)` fallback silently swapped in
        // vertex 0; we now error.
        let err = parse_vid_arg(&json!(-1_i64), "source").unwrap_err();
        assert!(err.to_string().contains("non-negative"), "error: {err}");
    }

    #[test]
    fn opt_u64_refuses_what_unwrap_or_turned_into_a_default() {
        let args = [json!(-1), json!(1.5), json!("2"), Value::Null, json!(7)];
        for (i, want) in [
            (0, "got -1"),
            (1, "got the float 1.5"),
            (2, "got the string"),
        ] {
            let msg = opt_u64(&args, i, "uni.algo.kCore", "k")
                .unwrap_err()
                .to_string();
            assert!(
                msg.starts_with(
                    "InvalidOption: uni.algo.kCore: option 'k' must be a non-negative integer"
                ),
                "{msg}"
            );
            assert!(msg.contains(want), "{msg}");
        }
        assert_eq!(opt_u64(&args, 3, "p", "k").unwrap(), None, "null is unset");
        assert_eq!(
            opt_u64(&args, 9, "p", "k").unwrap(),
            None,
            "absent is unset"
        );
        assert_eq!(opt_u64(&args, 4, "p", "k").unwrap(), Some(7));
        let msg = req_u64(&args, 3, "p", "k").unwrap_err().to_string();
        assert!(msg.contains("option 'k' is required"), "{msg}");
    }

    #[test]
    fn parse_vid_arg_rejects_wrong_type() {
        let err = parse_vid_arg(&json!(true), "source").unwrap_err();
        assert!(err.to_string().contains("`source`"), "error: {err}");
    }
}
