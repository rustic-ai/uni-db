// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithm procedure interface for Cypher integration.
//!
//! Procedures are registered with `AlgorithmRegistry` and can be invoked
//! via `CALL algo.name(...)` in Cypher queries.

use anyhow::{Result, anyhow};
use futures::Stream;
use serde_json::Value;
use std::pin::Pin;

/// Procedure signature for documentation and validation.
#[derive(Debug, Clone)]
pub struct ProcedureSignature {
    /// Required arguments: (name, type)
    pub args: Vec<(&'static str, ValueType)>,
    /// Optional arguments: (name, type, default)
    pub optional_args: Vec<(&'static str, ValueType, Value)>,
    /// Output columns: (name, type)
    pub yields: Vec<(&'static str, ValueType)>,
}

impl ProcedureSignature {
    /// Validate arguments against signature and fill defaults for optional args.
    ///
    /// # Errors
    ///
    /// Too few or too many arguments, or an argument of the wrong type. The
    /// error wraps an [`OptionError`](uni_common::options::OptionError) whose
    /// context is `procedure`, so the API reports
    /// `UniError::InvalidArgument { arg: procedure }` (Python:
    /// `UniInvalidArgumentError`).
    pub fn validate_args(&self, procedure: &str, mut args: Vec<Value>) -> Result<Vec<Value>> {
        use uni_common::options::{OptionError, OptionErrorKind};
        let refuse = |key: Option<&str>, kind, detail: String| {
            anyhow::Error::new(OptionError::new(procedure, key, kind, detail))
        };
        let req_count = self.args.len();
        let total_count = req_count + self.optional_args.len();

        if args.len() < req_count {
            let missing: Vec<&str> = self.args[args.len()..].iter().map(|(n, _)| *n).collect();
            return Err(refuse(
                missing.first().copied(),
                OptionErrorKind::Missing,
                format!(
                    "too few arguments: expected at least {req_count}, got {} (missing {})",
                    args.len(),
                    missing.join(", ")
                ),
            ));
        }

        if args.len() > total_count {
            return Err(refuse(
                None,
                OptionErrorKind::Invalid,
                format!(
                    "too many arguments: expected at most {total_count}, got {}",
                    args.len()
                ),
            ));
        }

        // Validate required args
        for (i, (name, ty)) in self.args.iter().enumerate() {
            if !ty.matches(&args[i]) {
                return Err(refuse(
                    Some(name),
                    OptionErrorKind::WrongType,
                    format!("argument '{name}' must be {ty:?}, got {}", args[i]),
                ));
            }
        }

        // Validate provided optional args and fill defaults for missing ones
        for (i, (name, ty, default)) in self.optional_args.iter().enumerate() {
            let idx = req_count + i;

            if idx < args.len() {
                // `null` is the "unset" value of an argument whose default is
                // `null` (`kCore.k`, `randomWalk.seed`); refusing it made a
                // config that set a later argument fail on an earlier one.
                let unset = args[idx].is_null() && default.is_null();
                if !unset && !ty.matches(&args[idx]) {
                    return Err(refuse(
                        Some(name),
                        OptionErrorKind::WrongType,
                        format!(
                            "optional argument '{name}' must be {ty:?}, got {}",
                            args[idx]
                        ),
                    ));
                }
            } else {
                args.push(default.clone());
            }
        }

        Ok(args)
    }
}

/// Value types for procedure signatures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Int,
    Float,
    String,
    Bool,
    List,
    Map,
    Node,
    Relationship,
    Path,
    Any,
}

impl ValueType {
    pub fn matches(&self, val: &Value) -> bool {
        match self {
            ValueType::Int => val.is_i64() || val.is_u64(),
            ValueType::Float => val.is_f64() || val.is_i64() || val.is_u64(),
            ValueType::String => val.is_string(),
            ValueType::Bool => val.is_boolean(),
            ValueType::List => val.is_array(),
            ValueType::Map => val.is_object(),
            ValueType::Node => val.is_string() || val.is_u64(), // VID string or u64
            ValueType::Relationship => val.is_u64() || val.is_object(),
            ValueType::Path => val.is_object(), // Path struct
            ValueType::Any => true,
        }
    }
}

/// Result row from algorithm execution.
#[derive(Debug, Clone)]
pub struct AlgoResultRow {
    /// Column values in order matching `yields`.
    pub values: Vec<Value>,
}

/// Trait for algorithm procedures.
///
/// Implement this to expose an algorithm via `CALL algo.name(...)`.
pub trait AlgoProcedure: Send + Sync {
    /// Procedure name (e.g., "algo.pageRank").
    fn name(&self) -> &str;

    /// Procedure signature for validation and documentation.
    fn signature(&self) -> ProcedureSignature;

    /// Execute against a pre-built [`crate::algo::GraphProjection`]
    /// (V2 `(graphRef, config)` form, used by Cypher / Named projection
    /// callers).
    ///
    /// `args[0]` and `args[1]` are placeholder empty arrays — the
    /// projection is supplied directly. Algorithm-specific args start
    /// at position 2.
    ///
    /// Default implementation rejects with `0x823 — algorithm does
    /// not support pre-built projections`. Override on algorithms
    /// whose first args are `(nodeLabels, edgeTypes, …)`; see
    /// [`crate::algo::procedure_template::GenericAlgoProcedure`] for
    /// the generic projection-aware base.
    fn execute_with_projection(
        &self,
        _ctx: AlgoContext,
        _args: Vec<Value>,
        _projection: crate::algo::GraphProjection,
    ) -> Pin<Box<dyn Stream<Item = Result<AlgoResultRow>> + Send + 'static>> {
        use futures::stream::{self, StreamExt};
        let name = self.name().to_owned();
        stream::once(async move {
            Err(anyhow!(
                "Algorithm `{name}` does not support pre-built projections; \
                 use Native graphRef instead"
            ))
        })
        .boxed()
    }

    /// Execute with native-terminal arguments — `(startNode, endNode,
    /// edgeType, …)` shape used by the cypher path family
    /// (`shortest_path`, `astar`, `all_simple_paths`). The algorithm
    /// is responsible for materialising its own
    /// [`crate::algo::GraphProjection`] from the edge-type schema or
    /// per-call inputs; no projection is supplied.
    ///
    /// Dispatched when [`Self::wants_native_terminals`] returns
    /// `true`. Default implementation rejects with `0x824`.
    fn execute_with_native_terminals(
        &self,
        _ctx: AlgoContext,
        _args: Vec<Value>,
    ) -> Pin<Box<dyn Stream<Item = Result<AlgoResultRow>> + Send + 'static>> {
        use futures::stream::{self, StreamExt};
        let name = self.name().to_owned();
        stream::once(async move {
            Err(anyhow!(
                "Algorithm `{name}` does not support native-terminals entry; \
                 override `execute_with_native_terminals` and set \
                 `wants_native_terminals = true`"
            ))
        })
        .boxed()
    }

    /// Execute as [`Self::execute_with_projection`] does, or without a
    /// `projection` as [`Self::execute_with_native_terminals`], and collect in
    /// `notices` what the algorithm says about its answer: that a bound cut it,
    /// or that a measure had not settled.
    ///
    /// The notices are complete once the stream has ended. The caller passes
    /// them on as warnings of the statement.
    ///
    /// The default forwards to those methods and collects nothing. An algorithm
    /// that can cut its answer overrides this method.
    fn execute_with_notices(
        &self,
        ctx: AlgoContext,
        args: Vec<Value>,
        projection: Option<crate::algo::GraphProjection>,
        _notices: &crate::algo::notices::Notices,
    ) -> Pin<Box<dyn Stream<Item = Result<AlgoResultRow>> + Send + 'static>> {
        match projection {
            Some(projection) => self.execute_with_projection(ctx, args, projection),
            None => self.execute_with_native_terminals(ctx, args),
        }
    }

    /// True if this algorithm consumes `(startNode, endNode, edgeType,
    /// …)` arguments and wants
    /// [`Self::execute_with_native_terminals`] dispatch instead of the
    /// projection-aware [`Self::execute_with_projection`] path. Default
    /// `false` — opt-in for the cypher path family.
    fn wants_native_terminals(&self) -> bool {
        false
    }

    /// Customise the [`crate::algo::ProjectionBuilder`] before
    /// `.build()` is called on the projection-aware dispatch path.
    /// Default applies [`Self::reverse_adjacency`]. Override to set edge
    /// weights or other algorithm-specific projection knobs.
    fn customize_projection(
        &self,
        builder: crate::algo::ProjectionBuilder,
        args: &[Value],
    ) -> crate::algo::ProjectionBuilder {
        builder.include_reverse(self.reverse_adjacency(args))
    }

    /// Whether the projection this algorithm reads must carry the reverse
    /// (in-edge) adjacency, given its algorithm-specific arguments.
    ///
    /// The algorithm decides this, not the caller: an algorithm that pulls
    /// through in-edges (PageRank) or reads both directions (bridges, label
    /// propagation) computes something else without them. A `graphRef`
    /// `includeReverse` that contradicts it is refused, and a named
    /// projection built without in-edges is refused for an algorithm that
    /// reads them. Default `true`, matching [`Self::customize_projection`].
    fn reverse_adjacency(&self, _specific_args: &[Value]) -> bool {
        true
    }

    /// Name of the argument that names the edge weight (or capacity)
    /// property, if the algorithm reads edge weights.
    ///
    /// A `graphRef` weight (`weightProperty` / `weightColumn`) is routed to
    /// this argument, and refused when it is `None`: the algorithm would
    /// ignore it. Default `None`.
    fn weight_arg(&self) -> Option<&'static str> {
        None
    }

    /// Config keys refused with a dedicated reason, as `(key, reason)`.
    ///
    /// For keys callers plausibly pass that the algorithm deliberately does
    /// not accept (write-back options on a read-only algorithm). Default
    /// empty: any undeclared key is refused as unknown.
    fn refused_keys(&self) -> &'static [(&'static str, &'static str)] {
        &[]
    }
}

use std::sync::Arc;
use uni_store::runtime::L0Manager;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::storage::manager::StorageManager;

/// Execution context for algorithm procedures.
pub struct AlgoContext {
    pub storage: Arc<StorageManager>,
    /// L0 manager for scanning in-memory vertices not yet flushed.
    pub l0_manager: Option<Arc<L0Manager>>,
    /// The calling query's property manager, for property values.
    ///
    /// Inside a transaction `storage` is version-pinned, and a property
    /// manager built over pinned storage hides the transaction's own writes
    /// (it treats the pin as a time-travel snapshot). Cypher reads property
    /// values through a manager over live storage; an algorithm must use the
    /// same one. `None` builds one over `storage`.
    pub property_manager: Option<Arc<PropertyManager>>,
}

impl AlgoContext {
    /// Create a new algorithm context.
    pub fn new(storage: Arc<StorageManager>, l0_manager: Option<Arc<L0Manager>>) -> Self {
        Self {
            storage,
            l0_manager,
            property_manager: None,
        }
    }

    /// Read property values through the calling query's property manager.
    #[must_use]
    pub fn with_property_manager(mut self, property_manager: Option<Arc<PropertyManager>>) -> Self {
        self.property_manager = property_manager;
        self
    }

    /// The property manager algorithms read values through: the calling
    /// query's, or a fresh one over [`Self::storage`].
    #[must_use]
    pub fn property_manager(&self) -> Arc<PropertyManager> {
        self.property_manager.clone().unwrap_or_else(|| {
            Arc::new(PropertyManager::new(
                Arc::clone(&self.storage),
                self.storage.schema_manager_arc(),
                uni_store::runtime::property_manager::PRIVATE_CACHE_BYTES,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sig() -> ProcedureSignature {
        ProcedureSignature {
            args: vec![("nodeLabels", ValueType::List)],
            optional_args: vec![
                ("k", ValueType::Int, Value::Null),
                ("seed", ValueType::Int, json!(3)),
            ],
            yields: vec![],
        }
    }

    #[test]
    fn null_is_the_unset_value_of_a_null_default() {
        let args = sig()
            .validate_args("test.proc", vec![json!([]), Value::Null, json!(5)])
            .expect("null for a null-default argument is unset");
        assert_eq!(args, vec![json!([]), Value::Null, json!(5)]);
        let err = sig()
            .validate_args("test.proc", vec![json!([]), json!(1), Value::Null])
            .expect_err("null for an argument with a non-null default is mistyped");
        assert!(err.to_string().contains("'seed'"), "{err}");
    }
}
