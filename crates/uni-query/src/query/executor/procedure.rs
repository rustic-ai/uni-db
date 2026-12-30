// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use super::core::*;
use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::sync::Arc;
use uni_common::Value;
use uni_common::semantics::equivalence_key;
use uni_cypher::ast::Expr;
use uni_plugin::traits::procedure::{ArgNames, ProcedureMode};

use crate::query::executor::procedure_host::{judge_call, judge_for};
use uni_store::QueryContext;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::storage::declared_values::DeclaredEntity;

fn success_result(success: bool) -> Result<Vec<HashMap<String, Value>>> {
    Ok(vec![HashMap::from([(
        "success".to_string(),
        Value::Bool(success),
    )])])
}

/// Mode of every procedure the executor dispatches by name rather than
/// through the plugin registry, and what its arguments name in the catalog
/// (for the policies that keep a principal from a label).
///
/// This table is the single source of truth for what those procedures may do.
/// The read-only oracle ([`crate::validate_read_only_with`]) and the
/// authorization verb come from it: a registry lookup cannot see these
/// procedures, so before this table they were all taken for reads, and a
/// read-only session ran `uni.admin.snapshot.restore()`. It also gates
/// dispatch: `Executor::execute_procedure` reaches its built-in arms only for
/// a name listed here, so a built-in added without a mode is not callable
/// rather than silently read-only.
///
/// Modes follow uni's `ProcedureMode` contract: `Schema` issues DDL, `Dbms` acts on the database as a whole
/// (storage files, snapshots, the catalog's conformance records) rather than
/// on graph rows. Any mode but `Read` is refused in a read-only context.
pub const BUILTIN_PROCEDURES: &[(&str, ProcedureMode, &[ArgNames])] = &[
    ("uni.admin.compact", ProcedureMode::Dbms, &[]),
    (
        "uni.admin.verifyEdgeEndpoints",
        ProcedureMode::Dbms,
        &[ArgNames::EdgeTypes],
    ),
    ("uni.admin.compactionStatus", ProcedureMode::Read, &[]),
    ("uni.admin.snapshot.create", ProcedureMode::Dbms, &[]),
    ("uni.admin.snapshot.list", ProcedureMode::Read, &[]),
    ("uni.admin.snapshot.restore", ProcedureMode::Dbms, &[]),
    ("uni.admin.snapshot.delete", ProcedureMode::Dbms, &[]),
    (
        "uni.schema.createLabel",
        ProcedureMode::Schema,
        &[ArgNames::Labels],
    ),
    (
        "uni.schema.createEdgeType",
        ProcedureMode::Schema,
        &[ArgNames::EdgeTypes, ArgNames::Labels, ArgNames::Labels],
    ),
    (
        "uni.schema.createIndex",
        ProcedureMode::Schema,
        &[ArgNames::Labels],
    ),
    (
        "uni.schema.createConstraint",
        ProcedureMode::Schema,
        &[ArgNames::Labels],
    ),
    (
        "uni.schema.dropLabel",
        ProcedureMode::Schema,
        &[ArgNames::Labels],
    ),
    (
        "uni.schema.dropEdgeType",
        ProcedureMode::Schema,
        &[ArgNames::EdgeTypes],
    ),
    (
        "uni.schema.dropIndex",
        ProcedureMode::Schema,
        &[ArgNames::Index],
    ),
    (
        "uni.schema.dropConstraint",
        ProcedureMode::Schema,
        &[ArgNames::Constraint],
    ),
];

/// Mode of the executor built-in procedure `name`, or `None` when `name` is
/// not one (it may still be a registered plugin procedure).
///
/// Matching is exact, as dispatch is: a differently cased name is not the
/// built-in and does not run it.
#[must_use]
pub fn builtin_procedure_mode(name: &str) -> Option<ProcedureMode> {
    BUILTIN_PROCEDURES
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, mode, _)| *mode)
}

/// What each argument of the executor built-in `name` names, or `None` when
/// `name` is not one.
#[must_use]
pub fn builtin_procedure_args(name: &str) -> Option<&'static [ArgNames]> {
    BUILTIN_PROCEDURES
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, _, args)| *args)
}

/// The arguments of each executor built-in, by position. One in brackets may
/// be left out.
const BUILTIN_ARGUMENTS: &[(&str, &[&str])] = &[
    ("uni.admin.compact", &[]),
    ("uni.admin.verifyEdgeEndpoints", &["[edgeType]"]),
    ("uni.admin.compactionStatus", &[]),
    ("uni.admin.snapshot.create", &["[name]"]),
    ("uni.admin.snapshot.list", &[]),
    ("uni.admin.snapshot.restore", &["snapshotId"]),
    ("uni.admin.snapshot.delete", &["snapshotId"]),
    ("uni.schema.createLabel", &["name", "config"]),
    (
        "uni.schema.createEdgeType",
        &["name", "sourceLabels", "targetLabels", "config"],
    ),
    ("uni.schema.createIndex", &["label", "property", "config"]),
    (
        "uni.schema.createConstraint",
        &["label", "type", "properties"],
    ),
    ("uni.schema.dropLabel", &["name"]),
    ("uni.schema.dropEdgeType", &["name"]),
    ("uni.schema.dropIndex", &["name"]),
    ("uni.schema.dropConstraint", &["name"]),
];

/// The first output of the executor built-in `name`, which every one of them
/// has; `None` for any other name.
pub(crate) fn builtin_procedure_output(name: &str) -> Option<&'static str> {
    builtin_procedure_mode(name)?;
    Some(match name {
        "uni.admin.compact" => "tables_optimized",
        "uni.admin.verifyEdgeEndpoints" => "edge_type",
        "uni.admin.compactionStatus" => "l1_runs",
        "uni.admin.snapshot.create" | "uni.admin.snapshot.list" => "snapshot_id",
        "uni.admin.snapshot.restore" | "uni.admin.snapshot.delete" => "status",
        _ => "success",
    })
}

/// Refuses a call of the executor built-in `name` with a number of arguments
/// it does not take; any other name passes.
///
/// # Errors
///
/// `SyntaxError: InvalidNumberOfArguments`
/// ([`uni_plugin::call::check_count`]).
pub(crate) fn check_builtin_procedure_count(
    name: &str,
    given: usize,
) -> std::result::Result<(), uni_common::UniError> {
    let Some((_, arguments)) = BUILTIN_ARGUMENTS.iter().find(|(n, _)| *n == name) else {
        return Ok(());
    };
    let arity = uni_plugin::call::Arity {
        least: arguments.iter().filter(|a| !a.starts_with('[')).count(),
        most: Some(arguments.len()),
    };
    let callee = uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Procedure, name);
    let signature = || format!("{name}({})", arguments.join(", "));
    uni_plugin::call::check_count(&callee, arity, signature, given)
}

/// Value type for procedure parameters and outputs.
#[derive(Debug, Clone, PartialEq)]
pub enum ProcedureValueType {
    /// Cypher STRING type.
    String,
    /// Cypher INTEGER type.
    Integer,
    /// Cypher FLOAT type.
    Float,
    /// Cypher NUMBER type (accepts both INTEGER and FLOAT).
    Number,
    /// Cypher BOOLEAN type.
    Boolean,
    /// Accepts any value type.
    Any,
}

/// Single parameter declaration for a registered procedure.
#[derive(Debug, Clone)]
pub struct ProcedureParam {
    /// Parameter name as declared in the procedure signature.
    pub name: String,
    /// Expected type for this parameter.
    pub param_type: ProcedureValueType,
}

/// Single output column declaration for a registered procedure.
#[derive(Debug, Clone)]
pub struct ProcedureOutput {
    /// Output column name as declared in the procedure signature.
    pub name: String,
    /// Type of the output column.
    pub output_type: ProcedureValueType,
}

/// A procedure registered at runtime with static mock data.
///
/// Used by the TCK harness to define test procedures that the query
/// engine can call via `CALL proc.name(args) YIELD columns`.
#[derive(Debug, Clone)]
pub struct RegisteredProcedure {
    /// Fully qualified procedure name (e.g. `test.my.proc`).
    pub name: String,
    /// Declared input parameters.
    pub params: Vec<ProcedureParam>,
    /// Declared output columns.
    pub outputs: Vec<ProcedureOutput>,
    /// Mock data rows keyed by column name.
    pub data: Vec<HashMap<String, Value>>,
}

/// Thread-safe registry of procedures.
///
/// **M4 bridge:** The legacy `procedures` hashmap holds test-only
/// `RegisteredProcedure` mock rows used by TCK step definitions. The new
/// `plugin_registry` field holds an `Arc<uni_plugin::PluginRegistry>`
/// that the M4 cutover commits route real procedure dispatch through.
/// Both coexist during the M4 coexistence window; once every consumer
/// switches to plugin-path dispatch, the legacy hashmap is removed.
#[derive(Debug, Default)]
pub struct ProcedureRegistry {
    procedures: std::sync::RwLock<HashMap<String, RegisteredProcedure>>,
    plugin_registry: std::sync::RwLock<Option<Arc<uni_plugin::PluginRegistry>>>,
}

impl ProcedureRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a procedure, replacing any existing one with the same name.
    pub fn register(&self, proc_def: RegisteredProcedure) {
        self.procedures
            .write()
            .expect("ProcedureRegistry lock poisoned")
            .insert(proc_def.name.clone(), proc_def);
    }

    /// Looks up a procedure by fully qualified name (legacy path).
    pub fn get(&self, name: &str) -> Option<RegisteredProcedure> {
        self.procedures
            .read()
            .expect("ProcedureRegistry lock poisoned")
            .get(name)
            .cloned()
    }

    /// Removes all registered procedures.
    pub fn clear(&self) {
        self.procedures
            .write()
            .expect("ProcedureRegistry lock poisoned")
            .clear();
    }

    /// Attach an [`uni_plugin::PluginRegistry`] for plugin-path dispatch.
    ///
    /// M4 bridge: callers configure this once at executor construction,
    /// and the procedure dispatch site consults the plugin registry for
    /// any qname not present in the legacy `procedures` hashmap.
    pub fn set_plugin_registry(&self, pr: Arc<uni_plugin::PluginRegistry>) {
        *self
            .plugin_registry
            .write()
            .expect("ProcedureRegistry plugin-registry lock poisoned") = Some(pr);
    }

    /// Snapshot of the currently attached plugin registry, if any.
    ///
    /// Used by the read executor to thread the host's `PluginRegistry`
    /// into the physical planner so consultation sites like
    /// `plan_vector_knn` can look up registered `IndexHandle`s. Returns
    /// `None` if `set_plugin_registry` was never called (e.g., low-level
    /// test setups that bypass `Uni::build`).
    pub fn plugin_registry(&self) -> Option<Arc<uni_plugin::PluginRegistry>> {
        self.plugin_registry
            .read()
            .expect("ProcedureRegistry plugin-registry lock poisoned")
            .clone()
    }

    /// Look up a procedure through the attached `PluginRegistry`, if any.
    ///
    /// Resolved by [`crate::resolve_plugin_in_scope`]: the session registry
    /// the statement's entry point installed, then the executor's
    /// instance-attached plugin registry. Returns `None` if neither has
    /// `qname`.
    pub fn get_plugin(
        &self,
        qname: &uni_plugin::QName,
    ) -> Option<std::sync::Arc<uni_plugin::registry::ProcedureEntry>> {
        let instance = self
            .plugin_registry
            .read()
            .expect("ProcedureRegistry plugin-registry lock poisoned")
            .clone();
        crate::resolve_plugin_in_scope(instance.as_ref(), |r| r.procedure(qname))
    }

    /// Resolve a user-facing procedure name (as written in `CALL X.Y.Z(...)`)
    /// to a registered plugin entry, applying the framework's namespace
    /// resolution rules:
    ///
    /// 1. If `user_qname` parses as `<namespace>.<local>`, try that exact
    ///    qname against the plugin registry.
    /// 2. Strip a leading `uni.` prefix if present, then try each known
    ///    built-in plugin namespace (`builtin`, `apoc-core`) with the
    ///    stripped local name. This lets user-facing names like
    ///    `uni.bitwise.and` route to plugins that registered under the
    ///    `apoc-core` namespace as `apoc-core.bitwise.and`.
    ///
    /// Future user plugins that want their qnames reachable as `uni.*`
    /// can declare their own namespace; the resolver will try the
    /// declared namespace before falling through.
    pub fn resolve_user_procedure(
        &self,
        user_qname: &str,
    ) -> Option<std::sync::Arc<uni_plugin::registry::ProcedureEntry>> {
        let instance = self
            .plugin_registry
            .read()
            .expect("ProcedureRegistry plugin-registry lock poisoned")
            .clone();
        crate::resolve_plugin_in_scope(instance.as_ref(), |r| {
            crate::user_procedure_in(r, user_qname)
        })
    }

    /// Look up an algorithm entry through the attached `PluginRegistry`.
    ///
    /// Resolved as [`Self::get_plugin`] resolves a procedure. Returns `None`
    /// if neither registry has `qname`.
    pub fn get_plugin_algorithm(
        &self,
        qname: &uni_plugin::QName,
    ) -> Option<std::sync::Arc<uni_plugin::registry::AlgorithmEntry>> {
        let instance = self
            .plugin_registry
            .read()
            .expect("ProcedureRegistry plugin-registry lock poisoned")
            .clone();
        crate::resolve_plugin_in_scope(instance.as_ref(), |r| r.algorithm_entry(qname))
    }

    /// Resolve a user-facing `CALL` name to a registered
    /// [`AlgorithmProvider`](uni_plugin::traits::algorithm::AlgorithmProvider)
    /// entry, applying the same namespace rules as
    /// [`Self::resolve_user_procedure`].
    ///
    /// Only reached on a procedure-table miss, so built-in `uni.algo.*`
    /// (registered as procedures) never route here — only algorithms
    /// registered purely as providers via `PluginRegistrar::algorithm`.
    pub fn resolve_user_algorithm(
        &self,
        user_qname: &str,
    ) -> Option<std::sync::Arc<uni_plugin::registry::AlgorithmEntry>> {
        let instance = self
            .plugin_registry
            .read()
            .expect("ProcedureRegistry plugin-registry lock poisoned")
            .clone();
        crate::resolve_plugin_in_scope(instance.as_ref(), |r| {
            crate::user_algorithm_in(r, user_qname)
        })
    }
}

/// The value in `row_idx` of the column `field` of a plugin's output.
///
/// # Errors
///
/// As [`output_value`](uni_plugin::convert::output_value).
fn arrow_scalar_to_value(
    procedure: &str,
    arr: &dyn arrow_array::Array,
    row_idx: usize,
    field: &arrow_schema::Field,
) -> std::result::Result<Value, uni_common::UniError> {
    use uni_plugin::convert::{Callee, CalleeKind, Slot};

    let identity = crate::query::df_graph::procedure_call::is_identity_field(field);
    let callee = Callee::new(CalleeKind::Procedure, procedure);
    let slot = Slot::Output(field.name());
    uni_plugin::convert::output_value(arr, row_idx, field, identity, &callee, slot)
}

/// Filters a full result map to only the requested yield items.
/// If `yield_items` is empty, returns the full result unchanged.
fn filter_yield_items(
    full_result: HashMap<String, Value>,
    yield_items: &[String],
) -> HashMap<String, Value> {
    if yield_items.is_empty() {
        return full_result;
    }
    yield_items
        .iter()
        .filter_map(|name| full_result.get(name).map(|val| (name.clone(), val.clone())))
        .collect()
}

impl Executor {
    /// Check stored edges against their types' declared endpoints, and record
    /// the types found clean so the planner may narrow on them.
    ///
    /// Backs `CALL uni.admin.verifyEdgeEndpoints([edgeType])`. Writes enforce a
    /// declaration, but a store written before that may hold edges that
    /// violate it, and its catalog marks such types
    /// [`EndpointConformance::Unverified`]. This flushes, so the edges still
    /// buffered in memory reach storage, then reads every edge of each such
    /// type that has a row in the main edges table -- deleted ones included,
    /// since a reader on an older snapshot can still see them -- and checks
    /// both endpoints' labels. A type with no violation is recorded
    /// `Verified` as of just before its read: every edge stored then was read,
    /// and every write since was enforced. A type with violations stays
    /// unverified and its counts are reported; the violating edges stay
    /// readable either way. A deleted violating edge counts until compaction
    /// drops its rows.
    ///
    /// One row per declared, active edge type considered: `edge_type`,
    /// `edges_checked`, `source_violations`, `target_violations` and
    /// `conformance` (`enforced`, `verified` or `unverified`, after the pass).
    /// A type already enforced or verified is reported without being read.
    ///
    /// # Errors
    /// On a forked session (the verification would describe the fork's branch
    /// but live in primary's catalog), without a writer, for an unknown
    /// `only` type, or when a read or the catalog save fails.
    pub(crate) async fn verify_edge_endpoints(
        &self,
        only: Option<&str>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        use uni_common::core::schema::{EndpointConformance, SchemaElementState};

        if self.storage.fork_scope().is_some() {
            return Err(anyhow!(
                "uni.admin.verifyEdgeEndpoints() runs on the primary database, not on a fork: \
                 a fork created before a verification keeps its own unverified view"
            ));
        }
        let writer = self.writer.as_ref().ok_or_else(|| {
            anyhow!("uni.admin.verifyEdgeEndpoints() requires a writable database")
        })?;
        if self.transaction_l0_override.is_some() {
            // The caller's own snapshot would be older than the read below,
            // and the pass waits for every such snapshot to end.
            return Err(anyhow!(
                "uni.admin.verifyEdgeEndpoints() cannot run inside a transaction"
            ));
        }
        let sm = self.storage.schema_manager_arc();
        let schema = sm.schema();
        if let Some(name) = only
            && schema.resolve_edge_type(name).is_none()
        {
            return Err(anyhow!(
                "Edge type '{name}' not found{}",
                schema.edge_type_hint(name)
            ));
        }
        let mut names: Vec<&String> = schema
            .edge_types
            .iter()
            .filter(|(n, m)| {
                matches!(m.state, SchemaElementState::Active) && only.is_none_or(|o| o == *n)
            })
            .map(|(n, _)| n)
            .collect();
        names.sort();

        // Flushed first so the read below covers edges still buffered in
        // memory, then read as of one version: every reader at that version or
        // later sees what the read saw plus enforced writes, minus deletes.
        let needs_read = names
            .iter()
            .any(|n| !schema.edge_types[*n].endpoint_conformance.is_conforming());
        let read_version = if needs_read {
            writer.flush_to_l1(None).await?;
            writer.l0_manager.pin_snapshot().started_at_version
        } else {
            0
        };

        let mut rows = Vec::with_capacity(names.len());
        for name in names {
            let meta = &schema.edge_types[name];
            let mut checked = 0usize;
            let mut src_bad = 0usize;
            let mut dst_bad = 0usize;
            let mut conformance = meta.endpoint_conformance.clone();
            if !conformance.is_conforming() {
                let edges = self
                    .storage
                    .find_edge_endpoints_by_type_at(name, read_version)
                    .await?;
                checked = edges.len();
                for (side, allowed, bad) in [
                    (0, &meta.src_labels, &mut src_bad),
                    (1, &meta.dst_labels, &mut dst_bad),
                ] {
                    if allowed.is_empty() {
                        continue;
                    }
                    let vids: Vec<uni_common::core::id::Vid> = edges
                        .iter()
                        .map(|(s, d)| if side == 0 { *s } else { *d })
                        .collect();
                    let known = self.storage.vids_carry_any_label(&vids, allowed);
                    for (vid, carries) in vids.iter().zip(known) {
                        let carries = match carries {
                            Some(c) => c,
                            // Not in the index: resolve through the writer,
                            // which reads every buffer and storage.
                            None => writer
                                .get_vertex_labels(*vid, None)
                                .await?
                                .unwrap_or_default()
                                .iter()
                                .any(|l| allowed.contains(l)),
                        };
                        if !carries {
                            *bad += 1;
                        }
                    }
                }
                if src_bad == 0 && dst_bad == 0 {
                    self.await_older_snapshots(read_version).await?;
                    // Stamped after the read: a fork created or a snapshot
                    // taken earlier may hold an edge deleted before the read,
                    // so those distrust this verification.
                    conformance = EndpointConformance::Verified {
                        at: chrono::Utc::now(),
                    };
                    sm.set_endpoint_conformance(name, conformance.clone())?;
                    // Saved per type, so a pass cut short by the statement
                    // timeout keeps what it verified. Catalog only: the pass
                    // changes no storage, so there is nothing to widen first.
                    sm.save().await?;
                }
            }
            rows.push(HashMap::from([
                ("edge_type".to_string(), Value::String(name.clone())),
                ("edges_checked".to_string(), Value::Int(checked as i64)),
                ("source_violations".to_string(), Value::Int(src_bad as i64)),
                ("target_violations".to_string(), Value::Int(dst_bad as i64)),
                (
                    "conformance".to_string(),
                    Value::String(conformance.as_str().to_string()),
                ),
            ]));
        }
        Ok(rows)
    }

    /// Wait until no transaction reads a snapshot older than `version`.
    ///
    /// Such a transaction can still see an edge deleted after its snapshot and
    /// before an endpoint verification's read at `version`; were the
    /// verification recorded while it runs, its plans would narrow over an
    /// edge the verification never checked.
    ///
    /// # Errors
    /// When older snapshots are still pinned after the wait.
    async fn await_older_snapshots(&self, version: u64) -> Result<()> {
        const WAIT: std::time::Duration = std::time::Duration::from_secs(10);
        const POLL: std::time::Duration = std::time::Duration::from_millis(20);
        let pins = self.storage.adjacency_manager().pinned_versions().clone();
        let started = std::time::Instant::now();
        loop {
            match pins.min_pinned() {
                Some(oldest) if oldest < version => {
                    if started.elapsed() >= WAIT {
                        return Err(anyhow!(
                            "uni.admin.verifyEdgeEndpoints(): a transaction opened before the \
                             verification (snapshot version {oldest} < {version}) is still open \
                             after {}s; commit or roll it back and retry",
                            WAIT.as_secs()
                        ));
                    }
                    tokio::time::sleep(POLL).await;
                }
                _ => return Ok(()),
            }
        }
    }

    /// Evaluate a procedure argument as a string, returning an error with the given description.
    async fn eval_string_arg<'a>(
        &'a self,
        arg: &Expr,
        description: &str,
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<String> {
        let empty_row = HashMap::new();
        self.evaluate_expr(arg, &empty_row, prop_manager, params, ctx)
            .await?
            .as_str()
            .ok_or_else(|| anyhow!("{} must be string", description))
            .map(|s| s.to_string())
    }

    pub(crate) async fn execute_procedure<'a>(
        &'a self,
        name: &str,
        (args, judged): (&[Expr], &crate::authz::CallJudged),
        yield_items: &[String],
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        // With a policy to ask, the arguments are evaluated once, judged, and
        // passed on by value: evaluating them again could give the procedure
        // another label than the one judged (`rand()`).
        let policies = judge_for(self.procedure_registry.as_ref(), &self.storage).is_active();
        let mut judged_params;
        let judged_args: Vec<Expr>;
        let (args, params) = if policies && !args.is_empty() {
            let empty_row = HashMap::new();
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(
                    self.evaluate_expr(arg, &empty_row, prop_manager, params, ctx)
                        .await?,
                );
            }
            judge_call(
                self.procedure_registry.as_ref(),
                &self.storage,
                name,
                judged,
                &values,
            )?;
            // A name no statement can write.
            let key = |i: usize| format!("\0procedure argument {i}");
            judged_args = (0..values.len()).map(|i| Expr::Parameter(key(i))).collect();
            judged_params = params.clone();
            judged_params.extend(values.into_iter().enumerate().map(|(i, v)| (key(i), v)));
            (judged_args.as_slice(), &judged_params)
        } else {
            judge_call(
                self.procedure_registry.as_ref(),
                &self.storage,
                name,
                judged,
                &[],
            )?;
            (args, params)
        };
        self.execute_judged_procedure(name, args, yield_items, prop_manager, params, ctx)
            .await
    }

    /// Runs a procedure whose call was authorized.
    async fn execute_judged_procedure(
        &self,
        name: &str,
        args: &[Expr],
        yield_items: &[String],
        prop_manager: &PropertyManager,
        params: &uni_common::Params,
        ctx: Option<&QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        // Only a classified built-in reaches the arms below; see
        // `BUILTIN_PROCEDURES`.
        if builtin_procedure_mode(name).is_none() {
            return self
                .execute_non_builtin_procedure(name, args, yield_items, prop_manager, params, ctx)
                .await;
        }
        check_builtin_procedure_count(name, args.len())?;
        // Of a name that was dropped, before the change is announced: it
        // replaces the state of the store.
        let creates = match name {
            "uni.schema.createLabel" => Some((DeclaredEntity::Label, "Label name", 1)),
            "uni.schema.createEdgeType" => Some((DeclaredEntity::EdgeType, "Edge type name", 3)),
            _ => None,
        };
        if let Some((entity, called, config_at)) = creates
            && let Some(config) = args.get(config_at)
        {
            let declared = self
                .eval_string_arg(&args[0], called, prop_manager, params, ctx)
                .await?;
            let config = self
                .evaluate_expr(config, &HashMap::new(), prop_manager, params, ctx)
                .await?;
            super::ddl_procedures::forget_dropped(self, &declared, entity, &config).await?;
        }
        let _change = if builtin_procedure_mode(name) == Some(ProcedureMode::Schema) {
            Some(self.begin_schema_change().await?)
        } else {
            None
        };
        match name {
            "uni.admin.compact" => {
                let stats = self.storage.compact().await?;
                let full_result = HashMap::from([
                    (
                        "tables_optimized".to_string(),
                        Value::Int(stats.tables_optimized as i64),
                    ),
                    (
                        "fragments_removed".to_string(),
                        Value::Int(stats.fragments_removed as i64),
                    ),
                    (
                        "fragments_added".to_string(),
                        Value::Int(stats.fragments_added as i64),
                    ),
                    (
                        "files_removed".to_string(),
                        Value::Int(stats.files_removed as i64),
                    ),
                    (
                        "files_added".to_string(),
                        Value::Int(stats.files_added as i64),
                    ),
                    (
                        "bytes_reclaimed".to_string(),
                        Value::Int(stats.bytes_reclaimed as i64),
                    ),
                    (
                        "semantic_passes".to_string(),
                        Value::Int(stats.semantic_passes as i64),
                    ),
                    (
                        "crdt_merges".to_string(),
                        Value::Int(stats.crdt_merges as i64),
                    ),
                    (
                        "duration_ms".to_string(),
                        Value::Int(stats.duration.as_millis() as i64),
                    ),
                ]);

                Ok(vec![filter_yield_items(full_result, yield_items)])
            }
            "uni.admin.verifyEdgeEndpoints" => {
                let only = match args.first() {
                    Some(arg) => Some(
                        self.eval_string_arg(arg, "edge type name", prop_manager, params, ctx)
                            .await?,
                    ),
                    None => None,
                };
                let rows = self.verify_edge_endpoints(only.as_deref()).await?;
                Ok(rows
                    .into_iter()
                    .map(|row| filter_yield_items(row, yield_items))
                    .collect())
            }
            "uni.admin.compactionStatus" => {
                let status = self.storage.compaction_status().map_err(|e| {
                    crate::typed_error::anyhow_with(
                        format!("Failed to get compaction status: {}", e),
                        e,
                    )
                })?;
                let full_result = HashMap::from([
                    ("l1_runs".to_string(), Value::Int(status.l1_runs as i64)),
                    ("l1_rows".to_string(), Value::Int(status.l1_rows as i64)),
                    (
                        "l1_estimated_bytes".to_string(),
                        Value::Int(status.l1_estimated_bytes as i64),
                    ),
                    (
                        "status_refreshes".to_string(),
                        Value::Int(status.status_refreshes as i64),
                    ),
                    (
                        "in_progress".to_string(),
                        Value::Bool(status.compaction_in_progress),
                    ),
                    (
                        "pending".to_string(),
                        Value::Int(status.compaction_pending as i64),
                    ),
                    (
                        "total_compactions".to_string(),
                        Value::Int(status.total_compactions as i64),
                    ),
                    (
                        "total_bytes_reclaimed".to_string(),
                        Value::Int(status.total_bytes_reclaimed as i64),
                    ),
                ]);

                Ok(vec![filter_yield_items(full_result, yield_items)])
            }
            "uni.admin.snapshot.create" => {
                let name = if !args.is_empty() {
                    Some(
                        self.eval_string_arg(&args[0], "Snapshot name", prop_manager, params, ctx)
                            .await?,
                    )
                } else {
                    None
                };

                let writer_arc = self
                    .writer
                    .as_ref()
                    .ok_or_else(|| anyhow!("Database is in read-only mode"))?;
                let writer: &uni_store::Writer = writer_arc.as_ref();
                let snapshot_id = writer.create_snapshot(name).await?;

                Ok(vec![HashMap::from([(
                    "snapshot_id".to_string(),
                    Value::String(snapshot_id),
                )])])
            }
            "uni.admin.snapshot.list" => {
                let snapshots = self.storage.snapshot_manager().sound_snapshots().await?;
                Ok(snapshots
                    .into_iter()
                    .map(|m| {
                        HashMap::from([
                            ("snapshot_id".to_string(), Value::String(m.snapshot_id)),
                            (
                                "name".to_string(),
                                m.name.map(Value::String).unwrap_or(Value::Null),
                            ),
                            (
                                "created_at".to_string(),
                                Value::String(m.created_at.to_rfc3339()),
                            ),
                            (
                                "version_hwm".to_string(),
                                Value::Int(m.version_high_water_mark as i64),
                            ),
                        ])
                    })
                    .collect())
            }
            "uni.admin.snapshot.restore" => {
                let id = self
                    .eval_string_arg(&args[0], "Snapshot ID", prop_manager, params, ctx)
                    .await?;

                if self.transaction_l0_override.is_some() {
                    // A restore cannot be undone by a rollback, and it refuses
                    // while any transaction is open.
                    return Err(anyhow!(
                        "uni.admin.snapshot.restore() cannot run inside a transaction"
                    ));
                }
                let writer = self
                    .writer
                    .as_ref()
                    .ok_or_else(|| anyhow!("Database is in read-only mode"))?;
                writer.restore_snapshot(&id).await?;
                if let Some(seen) = &self.state_seen {
                    seen.catch_up();
                }
                Ok(vec![HashMap::from([(
                    "status".to_string(),
                    Value::String("Restored".to_string()),
                )])])
            }
            "uni.admin.snapshot.delete" => {
                let id = self
                    .eval_string_arg(&args[0], "Snapshot ID", prop_manager, params, ctx)
                    .await?;
                if self.transaction_l0_override.is_some() {
                    // Unpinning versions cannot be undone by a rollback.
                    return Err(anyhow!(
                        "uni.admin.snapshot.delete() cannot run inside a transaction"
                    ));
                }
                let writer = self
                    .writer
                    .as_ref()
                    .ok_or_else(|| anyhow!("Database is in read-only mode"))?;
                writer.delete_snapshot(&id).await?;
                Ok(vec![HashMap::from([(
                    "status".to_string(),
                    Value::String("Deleted".to_string()),
                )])])
            }
            // DDL Procedures
            "uni.schema.createLabel" => {
                let empty_row = HashMap::new();
                let name = self
                    .eval_string_arg(&args[0], "Label name", prop_manager, params, ctx)
                    .await?;
                let config = self
                    .evaluate_expr(&args[1], &empty_row, prop_manager, params, ctx)
                    .await?;

                let success = super::ddl_procedures::create_label(
                    self,
                    self.writer.as_deref(),
                    &name,
                    &config,
                )
                .await?;
                success_result(success)
            }
            "uni.schema.createEdgeType" => {
                let empty_row = HashMap::new();
                let name = self
                    .eval_string_arg(&args[0], "Edge type name", prop_manager, params, ctx)
                    .await?;
                let src_val = self
                    .evaluate_expr(&args[1], &empty_row, prop_manager, params, ctx)
                    .await?;
                let dst_val = self
                    .evaluate_expr(&args[2], &empty_row, prop_manager, params, ctx)
                    .await?;
                let config = self
                    .evaluate_expr(&args[3], &empty_row, prop_manager, params, ctx)
                    .await?;

                // Convert src/dst to Vec<String>
                let src_labels = src_val
                    .as_array()
                    .ok_or(anyhow!("Source labels must be a list"))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(|s| s.to_string())
                            .ok_or(anyhow!("Label must be string"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let dst_labels = dst_val
                    .as_array()
                    .ok_or(anyhow!("Target labels must be a list"))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(|s| s.to_string())
                            .ok_or(anyhow!("Label must be string"))
                    })
                    .collect::<Result<Vec<_>>>()?;

                let success = super::ddl_procedures::create_edge_type(
                    self,
                    self.writer.as_deref(),
                    &name,
                    src_labels,
                    dst_labels,
                    &config,
                )
                .await?;
                success_result(success)
            }
            "uni.schema.createIndex" => {
                let empty_row = HashMap::new();
                let label = self
                    .eval_string_arg(&args[0], "Label", prop_manager, params, ctx)
                    .await?;
                let property = self
                    .eval_string_arg(&args[1], "Property", prop_manager, params, ctx)
                    .await?;
                let config = self
                    .evaluate_expr(&args[2], &empty_row, prop_manager, params, ctx)
                    .await?;

                let success =
                    super::ddl_procedures::create_index(&self.storage, &label, &property, &config)
                        .await?;
                success_result(success)
            }
            "uni.schema.createConstraint" => {
                let label = self
                    .eval_string_arg(&args[0], "Label", prop_manager, params, ctx)
                    .await?;
                let c_type = self
                    .eval_string_arg(&args[1], "Constraint type", prop_manager, params, ctx)
                    .await?;
                let empty_row = HashMap::new();
                let props_val = self
                    .evaluate_expr(&args[2], &empty_row, prop_manager, params, ctx)
                    .await?;

                let properties = props_val
                    .as_array()
                    .ok_or(anyhow!("Properties must be a list"))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(|s| s.to_string())
                            .ok_or(anyhow!("Property must be string"))
                    })
                    .collect::<Result<Vec<_>>>()?;

                let success =
                    super::ddl_procedures::create_constraint(self, &label, &c_type, properties)
                        .await?;
                success_result(success)
            }
            // The four `drop*` procedures share one shape: evaluate the
            // single string argument, dispatch to the matching DDL helper,
            // and report success. Only the argument label and the helper
            // differ.
            "uni.schema.dropLabel"
            | "uni.schema.dropEdgeType"
            | "uni.schema.dropIndex"
            | "uni.schema.dropConstraint" => {
                let description = match name {
                    "uni.schema.dropLabel" => "Label name",
                    "uni.schema.dropEdgeType" => "Edge type name",
                    "uni.schema.dropIndex" => "Index name",
                    _ => "Constraint name",
                };
                let target = self
                    .eval_string_arg(&args[0], description, prop_manager, params, ctx)
                    .await?;
                let success = match name {
                    "uni.schema.dropLabel" => {
                        self.refuse_drop_while_populated(
                            &target,
                            uni_store::storage::declared_values::DeclaredEntity::Label,
                        )
                        .await?;
                        super::ddl_procedures::drop_label(&self.storage, &target).await?
                    }
                    "uni.schema.dropEdgeType" => {
                        self.refuse_drop_while_populated(
                            &target,
                            uni_store::storage::declared_values::DeclaredEntity::EdgeType,
                        )
                        .await?;
                        super::ddl_procedures::drop_edge_type(&self.storage, &target).await?
                    }
                    "uni.schema.dropIndex" => {
                        super::ddl_procedures::drop_index(&self.storage, &target).await?
                    }
                    _ => {
                        self.refuse_constraint_ddl_on_fork()?;
                        super::ddl_procedures::drop_constraint(&self.storage, &target).await?
                    }
                };
                success_result(success)
            }
            _ => Err(anyhow!(
                "built-in procedure '{name}' is classified in BUILTIN_PROCEDURES \
                 but has no dispatch arm"
            )),
        }
    }

    /// Dispatches a procedure that is not an executor built-in: a plugin
    /// procedure, an algorithm provider, or a TCK mock procedure.
    async fn execute_non_builtin_procedure<'a>(
        &'a self,
        name: &str,
        args: &[Expr],
        yield_items: &[String],
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        // M4: Plugin path — consult the framework PluginRegistry
        // before falling back to the legacy TCK mock registry.
        if let Some(registry) = &self.procedure_registry
            && let Some(entry) = registry.resolve_user_procedure(name)
        {
            return self
                .execute_plugin_procedure(
                    name,
                    &entry,
                    args,
                    yield_items,
                    prop_manager,
                    params,
                    ctx,
                )
                .await;
        }

        // Algorithm-provider fallthrough (procedure-miss only): a
        // plugin registered purely via `PluginRegistrar::algorithm`
        // — e.g. a third-party graph algorithm under its own
        // namespace. Built-in `uni.algo.*` register as procedures
        // and are caught above, so they never reach here.
        if let Some(registry) = &self.procedure_registry
            && let Some(entry) = registry.resolve_user_algorithm(name)
        {
            return self
                .execute_algorithm_provider(
                    name,
                    &entry,
                    args,
                    yield_items,
                    prop_manager,
                    params,
                    ctx,
                )
                .await;
        }

        // Legacy TCK mock-procedure registry.
        if let Some(registry) = &self.procedure_registry
            && let Some(proc_def) = registry.get(name)
        {
            return self
                .execute_registered_procedure(
                    &proc_def,
                    args,
                    yield_items,
                    prop_manager,
                    params,
                    ctx,
                )
                .await;
        }
        Err(anyhow!("ProcedureNotFound: Unknown procedure '{}'", name))
    }

    /// Executes a procedure registered through the plugin framework.
    ///
    /// Evaluates argument `Expr`s to Values, converts them to
    /// `ColumnarValue` scalars, calls the plugin's `invoke()` to obtain
    /// a `SendableRecordBatchStream`, drains the stream, and converts the
    /// resulting Arrow batches to the legacy `Vec<HashMap<String, Value>>`
    /// shape the Executor expects.
    #[allow(clippy::too_many_arguments)] // mirrors the legacy execute_procedure signature
    async fn execute_plugin_procedure<'a>(
        &'a self,
        name: &str,
        entry: &uni_plugin::registry::ProcedureEntry,
        args: &[Expr],
        yield_items: &[String],
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        use datafusion::logical_expr::ColumnarValue;
        use futures::StreamExt;

        // Evaluate each arg expression to a Value, then map to a
        // ColumnarValue scalar for the plugin's invoke signature.
        let empty_row: HashMap<String, Value> = HashMap::new();
        let mut values: Vec<Value> = Vec::with_capacity(args.len());
        for arg in args {
            values.push(
                self.evaluate_expr(arg, &empty_row, prop_manager, params, ctx)
                    .await?,
            );
        }
        // The same arguments, null policy and outputs as on the vectorized
        // engine.
        let columnar_args: Vec<ColumnarValue> =
            crate::query::df_graph::procedure_call::procedure_call_args(entry, &values, name)
                .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
        if crate::query::df_graph::procedure_call::skipped_for_null(entry, &columnar_args).is_some()
        {
            return Ok(Vec::new());
        }
        let outputs = crate::query::df_graph::procedure_call::DeclaredOutputs::new(
            name,
            &entry.signature.yields,
            yield_items,
        );

        // The body reads the version-pinned storage inside a transaction, as
        // the outer query's own scans do, sees its L0 view, writes through its
        // writer (a declared `WRITE` procedure) and spends its budget: it runs
        // inside this poll, where the caller's timeout and cancellation cannot
        // reach it between two waits.
        let host =
            crate::query::executor::procedure_host::QueryProcedureHost::from_executor(self, ctx)?;
        let caller_deadline = self.procedure_budget(ctx).0.effective();
        // FU-1: propagate the in-flight principal so capability gates
        // (e.g., `Capability::ProcedureWrites` on
        // `uni.plugin.declareProcedure WRITE`) see the session's
        // authenticated user, not an anonymous default. The
        // host + principal -> ProcedureContext construction is
        // consolidated in `uni_plugin::host::build_procedure_context`.
        let principal = crate::current_principal();
        let pctx = crate::query::df_graph::procedure_call::caller_procedure_context(
            uni_plugin::host::build_procedure_context(&host, principal.as_deref()),
            caller_deadline,
        );
        let mut stream = entry
            .procedure
            .invoke(pctx, &columnar_args)
            .map_err(|e| crate::typed_error::anyhow_with(format!("Procedure '{name}': {e}"), e))?;

        // Collect every batch the plugin yields and convert to row-shaped
        // Value maps. Schema comes from the plugin signature's yields.
        let mut rows: Vec<HashMap<String, Value>> = Vec::new();
        while let Some(item) = stream.next().await {
            let batch = item.map_err(|e| {
                crate::typed_error::anyhow_with(format!("Procedure '{name}' stream error: {e}"), e)
            })?;
            let batch = outputs
                .convert(batch)
                .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
            for row_idx in 0..batch.num_rows() {
                let mut row: HashMap<String, Value> = HashMap::new();
                let schema = batch.schema();
                for col_idx in 0..batch.num_columns() {
                    let field = schema.field(col_idx);
                    // Not read, as on the vectorized engine: a value it
                    // cannot give would fail the call.
                    if !yield_items.is_empty() && !yield_items.contains(field.name()) {
                        continue;
                    }
                    let arr = batch.column(col_idx);
                    let v =
                        arrow_scalar_to_value(name, arr.as_ref(), row_idx, field).map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("Procedure '{name}': output decode: {e}"),
                                e,
                            )
                        })?;
                    row.insert(field.name().clone(), v);
                }
                rows.push(filter_yield_items(row, yield_items));
            }
        }
        Ok(rows)
    }

    /// Executes a graph algorithm registered as an [`AlgorithmProvider`].
    ///
    /// Evaluates arguments into the provider's positional JSON
    /// `config_json` contract, runs the provider against a host bridge
    /// built from this executor's storage and L0 snapshot (so the
    /// algorithm observes read-your-writes state), and drains the
    /// resulting Arrow stream into the legacy row shape.
    ///
    /// # Errors
    ///
    /// Returns an error if argument evaluation fails, the provider cannot
    /// start (e.g. the owning plugin lacks `HostQuery`), or an output
    /// batch cannot be decoded.
    #[allow(clippy::too_many_arguments)] // mirrors execute_plugin_procedure
    async fn execute_algorithm_provider<'a>(
        &'a self,
        name: &str,
        entry: &uni_plugin::registry::AlgorithmEntry,
        args: &[Expr],
        yield_items: &[String],
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        use futures::StreamExt;

        // Evaluate args to a positional JSON array — the provider
        // `config_json` contract shared with `AlgoProviderBridge`.
        let empty_row: HashMap<String, Value> = HashMap::new();
        let mut json_args: Vec<serde_json::Value> = Vec::with_capacity(args.len());
        for arg in args {
            let v = self
                .evaluate_expr(arg, &empty_row, prop_manager, params, ctx)
                .await?;
            json_args.push(uni_plugin::convert::value_json(v).map_err(|e| {
                crate::typed_error::anyhow_with(format!("Algorithm '{name}': {e}"), e)
            })?);
        }
        let config_json = serde_json::Value::Array(json_args).to_string();

        // Build the L0 snapshot from the query context (the simple
        // executor's `l0_manager` field is unset on the session read
        // path; L0 visibility flows through `QueryContext`). Mirrors the
        // planner path's `graph_ctx.l0_context()` construction so a
        // provider algorithm observes read-your-writes state.
        let l0_manager = ctx
            .and_then(|qc| crate::query::df_graph::L0Context::from_query_context(qc).read_view());

        // Guest Cypher/Named projections (issue #151 P3) resolve through a query
        // host with this statement's state: `nodeQuery` / `edgeQuery` observe
        // the L0 snapshot the outer projection does (`l0_manager`, above) and
        // spend the caller's budget, as a declared procedure's body does.
        let storage = self.effective_storage();
        let resolver_host =
            crate::query::executor::procedure_host::QueryProcedureHost::from_executor(self, ctx)?;
        let resolver = crate::procedures_plugin::algo::guest_graph_resolver(resolver_host);
        let mut stream = crate::procedures_plugin::algo::run_algorithm_provider(
            entry,
            storage,
            l0_manager,
            self.live_property_manager(),
            &config_json,
            Some(resolver),
        )
        .map_err(|e| crate::typed_error::anyhow_with(format!("Algorithm '{name}': {e}"), e))?;
        let outputs = crate::query::df_graph::procedure_call::DeclaredOutputs::new(
            name,
            &entry.provider.signature().output_fields,
            yield_items,
        );

        let mut rows: Vec<HashMap<String, Value>> = Vec::new();
        while let Some(item) = stream.next().await {
            let batch = item.map_err(|e| {
                crate::typed_error::anyhow_with(format!("Algorithm '{name}' stream error: {e}"), e)
            })?;
            let batch = outputs
                .convert(batch)
                .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
            for row_idx in 0..batch.num_rows() {
                let mut row: HashMap<String, Value> = HashMap::new();
                let schema = batch.schema();
                for col_idx in 0..batch.num_columns() {
                    let field = schema.field(col_idx);
                    // Not read, as on the vectorized engine: a value it
                    // cannot give would fail the call.
                    if !yield_items.is_empty() && !yield_items.contains(field.name()) {
                        continue;
                    }
                    let arr = batch.column(col_idx);
                    let v =
                        arrow_scalar_to_value(name, arr.as_ref(), row_idx, field).map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("Algorithm '{name}': output decode: {e}"),
                                e,
                            )
                        })?;
                    row.insert(field.name().clone(), v);
                }
                rows.push(filter_yield_items(row, yield_items));
            }
        }
        Ok(rows)
    }

    /// Executes a procedure from the external registry.
    ///
    /// Evaluates arguments, validates count and types against the procedure
    /// declaration, filters data rows by matching input columns, and projects
    /// the requested output columns.
    ///
    /// # Errors
    ///
    /// Returns `InvalidNumberOfArguments` if the argument count is wrong,
    /// or `InvalidArgumentType` if an argument has an incompatible type.
    async fn execute_registered_procedure<'a>(
        &'a self,
        proc_def: &RegisteredProcedure,
        args: &[Expr],
        yield_items: &[String],
        prop_manager: &'a PropertyManager,
        params: &'a uni_common::Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Vec<HashMap<String, Value>>> {
        let empty_row = HashMap::new();

        // Evaluate arguments
        let mut evaluated_args = Vec::with_capacity(args.len());
        for arg in args {
            evaluated_args.push(
                self.evaluate_expr(arg, &empty_row, prop_manager, params, ctx)
                    .await?,
            );
        }

        // Validate argument count
        if evaluated_args.len() != proc_def.params.len() {
            if evaluated_args.is_empty() && !proc_def.params.is_empty() {
                if yield_items.is_empty() {
                    // Standalone CALL — resolve implicit arguments from query parameters
                    let mut resolved = Vec::with_capacity(proc_def.params.len());
                    for param in &proc_def.params {
                        if let Some(val) = params.get(&param.name) {
                            resolved.push(val.clone());
                        } else {
                            return Err(anyhow!(
                                "MissingParameter: Procedure '{}' requires implicit argument '{}' \
                                 but it was not provided as a query parameter",
                                proc_def.name,
                                param.name
                            ));
                        }
                    }
                    evaluated_args = resolved;
                } else {
                    // In-query CALL with YIELD cannot use implicit arguments
                    return Err(anyhow!(
                        "InvalidArgumentPassingMode: Procedure '{}' requires explicit argument passing in in-query CALL",
                        proc_def.name
                    ));
                }
            } else {
                return Err(anyhow!(
                    "InvalidNumberOfArguments: Procedure '{}' expects {} argument(s), got {}",
                    proc_def.name,
                    proc_def.params.len(),
                    evaluated_args.len()
                ));
            }
        }

        // Validate argument types
        for (i, (arg_val, param)) in evaluated_args.iter().zip(&proc_def.params).enumerate() {
            if !arg_val.is_null() && !check_type_compatible(arg_val, &param.param_type) {
                return Err(anyhow!(
                    "InvalidArgumentType: Argument {} ('{}') of procedure '{}' has incompatible type",
                    i,
                    param.name,
                    proc_def.name
                ));
            }
        }

        // Filter data rows: keep rows where input columns match the provided args
        let filtered: Vec<&HashMap<String, Value>> = proc_def
            .data
            .iter()
            .filter(|row| {
                for (param, arg_val) in proc_def.params.iter().zip(&evaluated_args) {
                    if let Some(row_val) = row.get(&param.name)
                        && !values_match(row_val, arg_val)
                    {
                        return false;
                    }
                }
                true
            })
            .collect();

        // Collect output column names
        let output_names: Vec<&str> = proc_def.outputs.iter().map(|o| o.name.as_str()).collect();

        // Project output columns, applying yield_items filtering. With no
        // yield list, return every declared output column; otherwise route
        // through `filter_yield_items` over the data row.
        let results = filtered
            .into_iter()
            .map(|row| {
                if yield_items.is_empty() {
                    output_names
                        .iter()
                        .filter_map(|name| {
                            row.get(*name).map(|val| ((*name).to_string(), val.clone()))
                        })
                        .collect()
                } else {
                    filter_yield_items(row.clone(), yield_items)
                }
            })
            .collect();

        Ok(results)
    }
}

/// Checks whether a value is compatible with a procedure type.
fn check_type_compatible(val: &Value, expected: &ProcedureValueType) -> bool {
    match expected {
        ProcedureValueType::Any => true,
        ProcedureValueType::String => val.is_string(),
        ProcedureValueType::Boolean => val.is_bool(),
        ProcedureValueType::Integer => val.is_i64(),
        ProcedureValueType::Float => val.is_f64() || val.is_i64(),
        ProcedureValueType::Number => val.is_number(),
    }
}

/// Whether a table row's input column holds the argument given for it: the two
/// are equivalent, so a null argument selects the rows without a value.
pub(crate) fn values_match(row_val: &Value, arg_val: &Value) -> bool {
    equivalence_key(row_val) == equivalence_key(arg_val)
}

#[cfg(test)]
mod builtin_argument_tests {
    use super::*;

    /// A built-in without an entry would index arguments the call lacks.
    #[test]
    fn every_builtin_declares_its_arguments() {
        for (name, _, names) in BUILTIN_PROCEDURES {
            let entry = BUILTIN_ARGUMENTS.iter().find(|(n, _)| n == name);
            let (_, arguments) = entry.unwrap_or_else(|| panic!("{name} declares no arguments"));
            assert!(names.len() <= arguments.len(), "{name}");
        }
        assert_eq!(BUILTIN_ARGUMENTS.len(), BUILTIN_PROCEDURES.len());
    }

    #[test]
    fn a_builtin_refuses_a_wrong_number_of_arguments() {
        let create = "uni.schema.createLabel";
        assert!(check_builtin_procedure_count(create, 2).is_ok());
        let err = check_builtin_procedure_count(create, 1).unwrap_err();
        assert!(matches!(err, uni_common::UniError::Parse { .. }));
        assert!(err.to_string().contains("(name, config)"), "{err}");
        assert!(check_builtin_procedure_count("uni.admin.snapshot.create", 0).is_ok());
        assert!(check_builtin_procedure_count("uni.admin.compact", 1).is_err());
        assert!(check_builtin_procedure_count("t.other", 9).is_ok());
    }
}

#[cfg(test)]
mod arrow_scalar_to_value_tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray};
    use arrow_schema::{DataType as Dt, Field};
    use std::collections::HashMap as StdHashMap;

    fn large_binary(bytes: &[u8]) -> ArrayRef {
        std::sync::Arc::new(LargeBinaryArray::from(vec![Some(bytes)]))
    }

    fn plain_field(dt: Dt) -> Field {
        Field::new("col", dt, true)
    }

    fn raw_bytes_field(dt: Dt) -> Field {
        let mut md = StdHashMap::new();
        md.insert("uni_raw_bytes".to_string(), "true".to_string());
        Field::new("col", dt, true).with_metadata(md)
    }

    /// `LargeBinary` is how the framework transports a `CypherValue`, so a
    /// plugin yielding one must get its value back — not the wire bytes.
    ///
    /// `argtype_to_arrow` collapses `ArgType::CypherValue` to `LargeBinary`;
    /// the plugin *input* side already decodes it, and so does the DataFusion
    /// CALL path. Only this drain treated it as opaque.
    #[test]
    fn cypher_value_transport_is_decoded() {
        let encoded = uni_common::cypher_value_codec::encode(&Value::Int(42));
        let arr = large_binary(&encoded);
        let got = arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::LargeBinary))
            .expect("decode succeeds");
        assert_eq!(
            got,
            Value::Int(42),
            "a CypherValue-carrying LargeBinary column must decode, not surface as raw bytes"
        );
    }

    /// A string round-trips too — the codec, not a numeric special case.
    #[test]
    fn cypher_value_string_is_decoded() {
        let encoded = uni_common::cypher_value_codec::encode(&Value::String("hi".into()));
        let arr = large_binary(&encoded);
        let got = arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::LargeBinary))
            .expect("decode");
        assert_eq!(got, Value::String("hi".into()));
    }

    /// A column explicitly marked raw stays raw.
    ///
    /// `Bytes`, `CypherValue` and `Duration` all map to Arrow `LargeBinary` and
    /// are otherwise indistinguishable here, which is exactly why
    /// `uni_raw_bytes` exists (issue #93). This is the escape hatch for a
    /// plugin that genuinely yields opaque bytes.
    #[test]
    fn raw_bytes_marker_suppresses_decoding() {
        // Deliberately valid CypherValue bytes: only the marker should decide.
        let encoded = uni_common::cypher_value_codec::encode(&Value::Int(42));
        let arr = large_binary(&encoded);
        let got = arrow_scalar_to_value("p.q", arr.as_ref(), 0, &raw_bytes_field(Dt::LargeBinary))
            .expect("raw path succeeds");
        assert_eq!(
            got,
            Value::Bytes(encoded),
            "`uni_raw_bytes` must win over the codec"
        );
    }

    /// Bytes that are no encoded value are an error, naming no value.
    ///
    /// Whether they decode by chance must not decide what they are: a plugin
    /// that yields bytes declares `Binary`, or marks the column.
    #[test]
    fn undecodable_bytes_are_an_error() {
        let junk = vec![0xFFu8, 0xFE, 0xFD, 0x00, 0x01];
        let arr = large_binary(&junk);
        arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::LargeBinary))
            .expect_err("not an encoded value");
        let arr: ArrayRef =
            std::sync::Arc::new(arrow_array::BinaryArray::from(vec![Some(junk.as_slice())]));
        let got = arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::Binary));
        assert_eq!(
            got.expect("a Binary column holds bytes"),
            Value::Bytes(junk)
        );
    }

    /// Non-binary columns are untouched by any of this.
    #[test]
    fn other_types_are_unchanged() {
        let arr: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(7i64)]));
        let got =
            arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::Int64)).expect("int");
        assert_eq!(got, Value::Int(7));
    }

    /// The ids of an element a procedure makes up are past `i64::MAX`. They
    /// are no numbers, alone or in a list; the same number elsewhere is one.
    #[test]
    fn an_elements_ids_are_no_numbers() {
        use crate::query::df_graph::common::{edge_struct_fields, node_struct_fields};
        use uni_common::arrow_value::{CrdtCodec, encode_column};
        use uni_common::core::id::{Eid, Vid};

        let edge = Value::Edge(uni_common::Edge {
            eid: Eid::ephemeral(1),
            edge_type: "T".into(),
            src: Vid::ephemeral(2),
            dst: Vid::new(3),
            properties: StdHashMap::from([("x".to_owned(), Value::Int(4))]),
        });
        let node = Value::Node(uni_common::Node {
            vid: Vid::ephemeral(2),
            labels: vec!["L".into()],
            properties: StdHashMap::new(),
        });
        let list = |t: Dt| Dt::List(std::sync::Arc::new(Field::new("item", t, true)));
        let edges = Dt::Struct(edge_struct_fields());
        for (data_type, value) in [
            (edges.clone(), edge.clone()),
            (Dt::Struct(node_struct_fields()), node),
            (list(edges), Value::List(vec![edge])),
        ] {
            let field = plain_field(data_type);
            let cells = encode_column(&[Some(&value)], &field, CrdtCodec::NONE).expect("column");
            let got = arrow_scalar_to_value("p.q", cells.as_ref(), 0, &field).expect("element");
            assert_eq!(format!("{got:?}"), format!("{value:?}"));
        }

        let number = std::sync::Arc::new(arrow_array::UInt64Array::from(vec![1u64 << 63]));
        let record = arrow_array::StructArray::from(vec![(
            std::sync::Arc::new(Field::new("_vid", Dt::UInt64, true)),
            number as ArrayRef,
        )]);
        let field = plain_field(arrow_array::Array::data_type(&record).clone());
        let refused = arrow_scalar_to_value("p.q", &record, 0, &field);
        assert!(refused.is_err(), "{refused:?}");
    }

    /// Nulls stay null regardless of the field's metadata.
    #[test]
    fn nulls_are_preserved() {
        let arr: ArrayRef = std::sync::Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>]));
        let got = arrow_scalar_to_value("p.q", arr.as_ref(), 0, &plain_field(Dt::LargeBinary))
            .expect("null");
        assert_eq!(got, Value::Null);
    }
}

#[cfg(test)]
mod builtin_mode_tests {
    use super::{BUILTIN_PROCEDURES, ProcedureMode, builtin_procedure_mode};

    /// The dispatch `match` of `execute_judged_procedure`, as source text.
    fn dispatch_source() -> &'static str {
        let src = include_str!("procedure.rs");
        let start = src
            .find("async fn execute_judged_procedure(")
            .expect("execute_judged_procedure");
        let end = src[start..]
            .find("async fn execute_non_builtin_procedure<")
            .expect("execute_non_builtin_procedure")
            + start;
        &src[start..end]
    }

    /// Every `"uni.…"` literal the dispatch matches on is classified, and
    /// every classified name has an arm. An arm without a mode is not
    /// reachable (dispatch gates on the table), so this catches it at test
    /// time rather than as a "procedure not found" in production.
    #[test]
    fn every_dispatch_arm_is_classified_and_every_mode_dispatched() {
        let dispatch = dispatch_source();
        let mut arms = Vec::new();
        for (i, _) in dispatch.match_indices("\"uni.") {
            let rest = &dispatch[i + 1..];
            let name = &rest[..rest.find('"').expect("closing quote")];
            let after = rest[name.len() + 1..].trim_start();
            if after.starts_with("=>") || after.starts_with('|') {
                arms.push(name);
            }
        }
        assert!(!arms.is_empty(), "no arms found; the scan is broken");
        for arm in &arms {
            assert!(
                builtin_procedure_mode(arm).is_some(),
                "built-in `{arm}` has no mode in BUILTIN_PROCEDURES"
            );
        }
        for (name, _, _) in BUILTIN_PROCEDURES {
            assert!(
                arms.contains(name),
                "`{name}` is classified but not dispatched"
            );
        }
    }

    /// The administrative procedures that mutate are not reads.
    #[test]
    fn mutating_admin_procedures_are_dbms() {
        for name in [
            "uni.admin.compact",
            "uni.admin.verifyEdgeEndpoints",
            "uni.admin.snapshot.create",
            "uni.admin.snapshot.restore",
            "uni.admin.snapshot.delete",
        ] {
            assert_eq!(builtin_procedure_mode(name), Some(ProcedureMode::Dbms));
        }
        assert_eq!(
            builtin_procedure_mode("uni.admin.compactionStatus"),
            Some(ProcedureMode::Read)
        );
        assert_eq!(builtin_procedure_mode("UNI.ADMIN.COMPACT"), None);
    }
}
