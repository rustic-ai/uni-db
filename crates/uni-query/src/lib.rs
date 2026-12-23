// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Query execution layer for the Uni graph database.
//!
//! This crate provides OpenCypher query parsing, logical planning, and
//! execution against Uni's object-store-backed property graph.
//!
//! # Modules
//!
//! - [`query`] — planner, executor, DataFusion integration, pushdown logic
//! - [`types`] — public value types (`Value`, `Node`, `Edge`, `Path`, etc.)
//!
//! # Quick Start
//!
//! ```rust,ignore
//! let executor = Executor::root(storage);
//! let planner = PlannerEnv::detached(schema).planner();
//! let plan = planner.plan(cypher_ast)?;
//! let result = executor.execute_plan(plan, &params).await?;
//! ```

#![recursion_limit = "256"]

pub mod nlp;
pub mod procedures_plugin;
pub mod projection_store;
pub mod query;
pub mod typed_error;
pub mod types;

pub use query::df_graph::locy_profile::{
    LocyCommandProfile, LocyExecProfile, LocyIterationProfile, LocyPhaseLog, LocyPhaseProfile,
    LocyRuleProfile, LocyStratumProfile,
};
pub use query::executor::core::{OperatorStats, ProfileOutput};
pub use query::executor::plan_shape;
pub use query::executor::procedure::{
    BUILTIN_PROCEDURE_MODES, ProcedureOutput, ProcedureParam, ProcedureRegistry,
    ProcedureValueType, RegisteredProcedure, builtin_procedure_mode,
};
pub use query::executor::write::coerce_declared_value;
pub use query::executor::{CustomFunctionRegistry, CustomScalarFn, Executor, ResultNormalizer};
// M8.6: session-scoped plugin registry plumbing. Host crates wrap their
// per-query execution paths with `scoped_with_session_plugin_registry`;
// the executor consults `current_session_plugin_registry` at the UDF /
// procedure / Locy-aggregate resolution sites.
pub use query::deep_stack;
pub use query::df_udfs_plugin::{
    CURRENT_PRINCIPAL, SESSION_PLUGIN_REGISTRY, current_principal, current_session_plugin_registry,
    maybe_scope_with_principal, scoped_with_principal, scoped_with_session_context,
    scoped_with_session_plugin_registry,
};
pub use query::df_udfs_plugin::{
    INSTANCE_PLUGIN_REGISTRY, PluginContext, current_instance_plugin_registry,
    find_plugin_aggregate, is_plugin_aggregate, resolve_plugin, resolve_plugin_in_scope,
    scoped_with_locy_context, user_algorithm_in, user_procedure_in,
};
pub use query::planner::{
    CostEstimates, CountExpr, ExplainOutput, ForkIndexLookup, FusionKind, IndexUsage, LogicalPlan,
    ParamBinding, PlannerEnv, QueryPlanner, fuse_create_set, resolve_traversal_endpoints,
    rewrite_for_fork_fusion,
};
pub use types::{
    Edge, ExecuteResult, FromValue, Node, Path, QueryCursor, QueryMetrics, QueryResult,
    QueryWarning, Row, Value,
};
pub use uni_cypher::ast::{Query as CypherQuery, TimeTravelSpec};
use uni_plugin::traits::procedure::ProcedureMode;

/// Validate that a query AST contains only read clauses.
///
/// Rejects any query that contains CREATE, MERGE, DELETE, SET, REMOVE,
/// or schema commands, **including writes nested inside a `CALL { … }`
/// subquery**, and calls to executor built-in procedures whose mode is not
/// `Read` ([`BUILTIN_PROCEDURE_MODES`]: `uni.admin.compact`,
/// `uni.admin.snapshot.restore`, the `uni.schema.create*`/`drop*` DDL
/// procedures, …).
///
/// Registered plugin procedures are not classified here because their
/// read/write nature is registry-dependent; use [`validate_read_only_with`] to
/// also reject write procedures when a classifier is available.
///
/// # Errors
///
/// Returns `Err(message)` describing the first write clause found. Used to
/// enforce read-only access for time-travel queries (`VERSION AS OF` /
/// `TIMESTAMP AS OF`), session prepared queries and `Session::query`.
pub fn validate_read_only(query: &CypherQuery) -> Result<(), String> {
    validate_read_only_with(query, &|_| false)
}

/// Like [`validate_read_only`], but also rejects procedure calls that
/// `is_write_procedure` classifies as mutating.
///
/// The predicate receives the procedure name (e.g. `"db.create.something"`) and
/// returns `true` if invoking it could mutate the graph or schema. Callers that
/// hold a plugin registry can back it with the registered `ProcedureMode`.
/// An executor built-in procedure is classified by [`BUILTIN_PROCEDURE_MODES`]
/// and never reaches the predicate: the registry does not hold built-ins, so a
/// registry-backed predicate would call every one of them a read.
///
/// # Errors
///
/// Returns `Err(message)` describing the first write clause, write subquery, or
/// write procedure found.
pub fn validate_read_only_with(
    query: &CypherQuery,
    is_write_procedure: &dyn Fn(&str) -> bool,
) -> Result<(), String> {
    check_read_only(query, &|name| match builtin_procedure_mode(name) {
        Some(mode) => !matches!(mode, ProcedureMode::Read),
        None => is_write_procedure(name),
    })
}

/// The most privileged mode among the procedures `query` calls, at any
/// depth (`CALL { … }` subqueries, `UNION` arms, `EXPLAIN`, time travel), or
/// `None` when it calls none.
///
/// Built-ins are classified by [`BUILTIN_PROCEDURE_MODES`]; any other name by
/// `registered_mode`, and an unknown name counts as `Read` (it fails at
/// execution). Ranking, lowest first: `Read`, `Write`, `Schema`, `Dbms`.
/// Used to choose the authorization verb (`dbms`, `schema`) and to route a
/// `Dbms` statement outside a transaction.
#[must_use]
pub fn strongest_procedure_mode(
    query: &CypherQuery,
    registered_mode: &dyn Fn(&str) -> Option<ProcedureMode>,
) -> Option<ProcedureMode> {
    fn rank(mode: ProcedureMode) -> u8 {
        match mode {
            ProcedureMode::Read => 0,
            ProcedureMode::Write => 1,
            ProcedureMode::Schema => 2,
            // `ProcedureMode` is non-exhaustive: a mode added later ranks
            // with the most privileged, failing closed.
            _ => 3,
        }
    }
    let mut strongest: Option<ProcedureMode> = None;
    for_each_procedure(query, &mut |name| {
        let mode = builtin_procedure_mode(name)
            .or_else(|| registered_mode(name))
            .unwrap_or(ProcedureMode::Read);
        if strongest.is_none_or(|s| rank(mode) > rank(s)) {
            strongest = Some(mode);
        }
    });
    strongest
}

/// Whether `query` is an administrative statement: it calls at least one
/// `Dbms`-mode procedure and otherwise only reads (no write clause, no
/// mutating schema command, no `Write`/`Schema` procedure).
///
/// Such a statement acts on the database as a whole and cannot be undone by
/// a rollback, so `Session::run` executes it outside a transaction: an
/// administration command runs in auto-commit only.
#[must_use]
pub fn is_admin_statement(
    query: &CypherQuery,
    registered_mode: &dyn Fn(&str) -> Option<ProcedureMode>,
) -> bool {
    let mode = |name: &str| builtin_procedure_mode(name).or_else(|| registered_mode(name));
    strongest_procedure_mode(query, registered_mode).is_some_and(|m| {
        !matches!(
            m,
            ProcedureMode::Read | ProcedureMode::Write | ProcedureMode::Schema
        )
    }) && check_read_only(query, &|name| {
        matches!(
            mode(name),
            Some(ProcedureMode::Write | ProcedureMode::Schema)
        )
    })
    .is_ok()
}

/// The name of every procedure `query` calls, at any depth, in call order
/// (the walk of [`strongest_procedure_mode`]).
///
/// For gates that depend on a procedure's declaration beyond its mode, such
/// as its declared side effects.
#[must_use]
pub fn called_procedures(query: &CypherQuery) -> Vec<String> {
    let mut names = Vec::new();
    for_each_procedure(query, &mut |name| names.push(name.to_owned()));
    names
}

/// Calls `f` with the name of every procedure `query` calls, at any depth:
/// `CALL { … }` bodies, `UNION` arms, `EXPLAIN`, time travel, `FOREACH`
/// bodies and expression subqueries (`EXISTS`, `COUNT`, `COLLECT`).
fn for_each_procedure(query: &CypherQuery, f: &mut dyn FnMut(&str)) {
    use uni_cypher::ast::{CallKind, Clause};
    use uni_cypher::visit::{Visitor, walk_clause};

    struct Procedures<'a> {
        f: &'a mut dyn FnMut(&str),
    }
    impl Visitor for Procedures<'_> {
        fn visit_clause(&mut self, clause: &Clause) {
            if let Clause::Call(call) = clause
                && let CallKind::Procedure { procedure, .. } = &call.kind
            {
                (self.f)(procedure);
            }
            walk_clause(self, clause);
        }
    }
    Procedures { f }.visit_query(query);
}

/// The read-only walk behind [`validate_read_only_with`], classifying each
/// procedure by `is_write_procedure` alone.
///
/// Built on [`uni_cypher::visit`], so it reaches every clause at any depth: a
/// `FOREACH` body, a `CALL { … }` body, a `UNION` arm and the body of an
/// expression subquery. It used to match the top-level clauses and end in
/// `_ => {}`, which let `FOREACH (… | SET …)` through `Session::query` and
/// authorized it under `"read"`.
fn check_read_only(
    query: &CypherQuery,
    is_write_procedure: &dyn Fn(&str) -> bool,
) -> Result<(), String> {
    use uni_cypher::ast::{CallKind, Clause, SchemaCommand};
    use uni_cypher::visit::{Visitor, walk_clause};

    struct ReadOnly<'a> {
        is_write_procedure: &'a dyn Fn(&str) -> bool,
        error: Option<String>,
    }
    impl Visitor for ReadOnly<'_> {
        fn visit_clause(&mut self, clause: &Clause) {
            if self.error.is_some() {
                return;
            }
            if clause.is_write() {
                self.error = Some(
                    "Write clauses (CREATE, MERGE, DELETE, SET, REMOVE, FOREACH) are not \
                     allowed in a read-only context"
                        .to_string(),
                );
                return;
            }
            if let Clause::Call(call) = clause
                && let CallKind::Procedure { procedure, .. } = &call.kind
                && (self.is_write_procedure)(procedure)
            {
                self.error = Some(format!(
                    "Write procedure CALL {procedure}(...) is not allowed in a read-only context"
                ));
                return;
            }
            walk_clause(self, clause);
        }

        fn visit_schema_command(&mut self, command: &SchemaCommand) {
            if self.error.is_none() && !command.is_read_only() {
                self.error = Some(
                    "Mutating schema commands are not allowed in read-only context".to_string(),
                );
            }
        }
    }

    let mut check = ReadOnly {
        is_write_procedure,
        error: None,
    };
    check.visit_query(query);
    check.error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod read_only_oracle_tests {
    use super::*;

    fn parse(cypher: &str) -> CypherQuery {
        uni_cypher::parse(cypher).expect("parse")
    }

    /// A built-in's table mode wins over the predicate, so a registry that
    /// cannot see built-ins does not make them reads.
    #[test]
    fn builtin_mutating_procedures_are_not_read_only() {
        for cypher in [
            "CALL uni.admin.snapshot.restore('s')",
            "CALL uni.admin.snapshot.delete('s')",
            "CALL uni.admin.compact() YIELD tables_optimized RETURN tables_optimized",
            "CALL { CALL uni.admin.snapshot.create('x') YIELD snapshot_id \
             RETURN snapshot_id } RETURN 1",
            "RETURN 1 AS a UNION CALL uni.schema.dropLabel('L') YIELD success \
             RETURN success AS a",
            "EXPLAIN CALL uni.admin.verifyEdgeEndpoints()",
        ] {
            let q = parse(cypher);
            assert!(validate_read_only(&q).is_err(), "{cypher}");
            assert!(validate_read_only_with(&q, &|_| false).is_err(), "{cypher}");
        }
        for cypher in [
            "CALL uni.admin.compactionStatus()",
            "CALL uni.admin.snapshot.list()",
        ] {
            assert!(validate_read_only(&parse(cypher)).is_ok(), "{cypher}");
        }
    }

    #[test]
    fn strongest_mode_and_admin_statement() {
        let none = |_: &str| None;
        let q = parse("CALL uni.admin.snapshot.restore('s')");
        assert_eq!(
            strongest_procedure_mode(&q, &none),
            Some(ProcedureMode::Dbms)
        );
        assert!(is_admin_statement(&q, &none));
        let q = parse("CALL uni.schema.createLabel('L', {})");
        assert_eq!(
            strongest_procedure_mode(&q, &none),
            Some(ProcedureMode::Schema)
        );
        assert!(!is_admin_statement(&q, &none));
        // A DBMS call alongside a graph write is not purely administrative.
        let q = parse("CALL uni.admin.compact() YIELD duration_ms CREATE (:T) RETURN 1");
        assert!(!is_admin_statement(&q, &none));
        let q = parse("MATCH (n) RETURN n");
        assert_eq!(strongest_procedure_mode(&q, &none), None);
        assert!(!is_admin_statement(&q, &none));
        // A registered DBMS procedure is administrative too.
        let reg = |n: &str| (n == "my.admin").then_some(ProcedureMode::Dbms);
        assert!(is_admin_statement(&parse("CALL my.admin()"), &reg));
    }

    /// A write reached through any context is a write (RFC 2026-12-19, K2):
    /// the walk used to look at top-level clauses only, so a `FOREACH` body
    /// passed as a read.
    #[test]
    fn writes_in_every_context_are_not_read_only() {
        for cypher in [
            "MATCH (n) FOREACH (x IN [1] | SET n.p = x)",
            "FOREACH (x IN [1, 1] | MERGE (:N {k: x}))",
            "MATCH (n) FOREACH (x IN [1] | FOREACH (y IN [2] | REMOVE n.p))",
            "MATCH (n) WHERE EXISTS { MATCH (n) CALL { CREATE (:X) } } RETURN n",
            "CALL { MATCH (n) FOREACH (x IN [1] | DETACH DELETE n) } RETURN 1",
        ] {
            assert!(validate_read_only(&parse(cypher)).is_err(), "{cypher}");
        }
    }

    /// A write procedure is found inside an expression subquery too, and its
    /// mode is counted by `strongest_procedure_mode`.
    #[test]
    fn procedures_inside_expression_subqueries_are_classified() {
        let q = parse("MATCH (n) WHERE EXISTS { CALL uni.admin.snapshot.restore('s') } RETURN n");
        assert!(validate_read_only(&q).is_err());
        assert_eq!(
            strongest_procedure_mode(&q, &|_| None),
            Some(ProcedureMode::Dbms)
        );
    }
}
