// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Locy engine integration: wires the Locy compiler and native execution engine to the real database.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use uni_common::{Result, UniError, Value};
use uni_cypher::ast::{Expr, Pattern, Query};
use uni_locy::types::CompiledCommand;
use uni_locy::{
    CommandResult, CompiledProgram, DerivedFactSet, FactRow, LocyCompileError, LocyConfig,
    LocyError, LocyStats, RuntimeWarning, RuntimeWarningCode,
};
use uni_query::QueryMetrics;
use uni_query::deep_stack::{self, DropOnStack, OnStack};

use crate::api::impl_query::{QueryOverrides, query_timed_out_error};
use crate::api::locy_result::LocyResult;
use crate::api::statement::{StatementRun, TxView, whole};
use crate::api::statement_hooks::ProgramObservation;
use crate::api::statement_stack::{program_limits, run_program, stack_for_locy};
use uni_query::query::df_graph::locy_ast_builder::build_match_return_query;
use uni_query::query::df_graph::locy_delta::{RowRelation, RowStore};
use uni_query::query::df_graph::locy_derive::CollectedDeriveOutput;
use uni_query::query::df_graph::locy_eval::record_batches_to_locy_rows;
use uni_query::query::df_graph::locy_explain::ProvenanceStore;
use uni_query::query::df_graph::locy_sequence::{
    CommandFacts, CommandSequence, SequencePrograms, SequenceScope, reads_facts,
};
use uni_query::query::df_graph::{DerivedFactSource, LocyExecutionContext};
use uni_store::storage::store_state::SeenState;

/// Session-level registry for pre-compiled Locy rules.
///
/// Rules registered here are automatically merged into subsequent `evaluate()`
/// calls, eliminating the need to redeclare rules across multiple evaluations
/// (e.g., baseline, EXPLAIN, ASSUME, ABDUCE in notebooks).
///
/// A copy and the drop get the stack that the deepest rule needs.
#[derive(Debug, Default)]
pub struct LocyRuleRegistry {
    /// Compiled rules indexed by rule name.
    pub rules: HashMap<String, uni_locy::types::CompiledRule>,
    /// Strata from registered programs, for execution ordering.
    pub strata: Vec<uni_locy::types::Stratum>,
    /// Registered source programs, the durable source of truth for the
    /// registry. Compiled state is a pure function of this list.
    pub sources: Vec<crate::api::locy_rule_catalog::RegisteredSource>,
    /// Modules declared by registered programs: module name to the short
    /// names of the rules it defines.
    ///
    /// A `MODULE a.b` program's rules are catalogued as `a.b.<rule>`; this is
    /// the map a later program's `USE a.b` resolves against. Rebuilt with the
    /// rules, so it is a pure function of `sources` too.
    pub modules: HashMap<String, Vec<String>>,
}

impl Clone for LocyRuleRegistry {
    fn clone(&self) -> Self {
        deep_stack::run(self.stack(), || Self {
            rules: self.rules.clone(),
            strata: self.strata.clone(),
            sources: self.sources.clone(),
            modules: self.modules.clone(),
        })
    }
}

impl Drop for LocyRuleRegistry {
    fn drop(&mut self) {
        deep_stack::run(self.stack(), || {
            self.rules.clear();
            self.strata.clear();
        });
    }
}

impl LocyRuleRegistry {
    /// The extra stack that copying, dropping or running the rules takes; 0
    /// for all but very deep ones.
    pub(crate) fn stack(&self) -> usize {
        self.sources
            .iter()
            .map(|registered| stack_for_locy(&registered.source))
            .max()
            .unwrap_or(0)
    }

    /// Records the rules a program declaring `module` added, under that module.
    ///
    /// `rule_names` are catalog keys; only those qualified by `module` belong
    /// to it (a rule named with an explicit dot of its own does not).
    fn record_module<'n>(
        &mut self,
        module: Option<&str>,
        rule_names: impl IntoIterator<Item = &'n String>,
    ) {
        let Some(module) = module else {
            return;
        };
        let prefix = format!("{module}.");
        let entry = self.modules.entry(module.to_string()).or_default();
        for name in rule_names {
            if let Some(short) = name.strip_prefix(&prefix)
                && !entry.iter().any(|r| r == short)
            {
                entry.push(short.to_string());
            }
        }
        entry.sort();
    }
}

/// The module a parsed program declares, if any.
fn declared_module(ast: &uni_cypher::locy_ast::LocyProgram) -> Option<String> {
    ast.module.as_ref().map(|m| m.name.to_string())
}

/// The config registered programs compile under: the neural-predicate preview
/// gate off, as registration has always compiled.
fn registration_config() -> LocyConfig {
    LocyConfig {
        neural_predicates_preview: false,
        ..Default::default()
    }
}

/// Merge a session's registered rules into a freshly compiled program.
///
/// Registered rules fill any `rule_catalog` slot the program does not already
/// define. Only the registered *strata* the program can actually reach are
/// prepended, and the program's own strata are rebased above them so the
/// registered ones run first and stratum ids stay dense.
///
/// The catalog is merged in full while the strata are filtered, because the two
/// carry different risk. A catalog entry is inert metadata consulted during
/// planning; a stratum is *evaluated*. Merging every stratum made each
/// registered rule run in every program, so a single registered rule taking a
/// parameter made that parameter mandatory for programs referencing no rule at
/// all. Filtering the catalog instead would risk manufacturing spurious
/// "unknown rule" errors, so it stays complete and every existing failure path
/// behaves exactly as before.
///
/// Reachability is computed by [`uni_locy::prune`]; a reference to a rule that
/// does not exist is already rejected at compile time, so pruning cannot turn a
/// missing rule into a silently empty result.
///
/// Every clause's binding plan is recomputed against the merged catalog, since
/// a program clause referencing a registered rule had none until now.
///
/// # Errors
///
/// A binding error from [`uni_locy::attach_binding_plans`].
pub(crate) fn merge_registered_rules(
    compiled: &mut CompiledProgram,
    registry: &LocyRuleRegistry,
) -> std::result::Result<(), LocyCompileError> {
    if registry.rules.is_empty() {
        return Ok(());
    }
    for (name, rule) in &registry.rules {
        compiled
            .rule_catalog
            .entry(name.clone())
            .or_insert_with(|| rule.clone());
    }

    let seeds = uni_locy::prune::collect_referenced_rule_names(compiled);
    let keep = uni_locy::prune::reachable_pool_strata(&seeds, &registry.strata);

    // Renumber the retained strata densely. `remap` is keyed on the original
    // `id` rather than the pool index so it stays correct if a future registry
    // path ever assigns non-dense ids. Edges to pruned strata are dropped
    // rather than left dangling; nothing reads `depends_on` at run time, but a
    // coherent graph keeps plan dumps readable.
    let mut remap: HashMap<usize, usize> = HashMap::with_capacity(keep.len());
    let mut merged_strata: Vec<uni_locy::types::Stratum> =
        Vec::with_capacity(keep.len() + compiled.strata.len());
    for (new_id, &index) in keep.iter().enumerate() {
        let mut stratum = registry.strata[index].clone();
        remap.insert(stratum.id, new_id);
        stratum.id = new_id;
        stratum.depends_on = stratum
            .depends_on
            .iter()
            .filter_map(|d| remap.get(d).copied())
            .collect();
        merged_strata.push(stratum);
    }

    let base_id = merged_strata.len();
    for stratum in &mut compiled.strata {
        stratum.id += base_id;
        stratum.depends_on = stratum.depends_on.iter().map(|d| d + base_id).collect();
    }
    merged_strata.append(&mut compiled.strata);
    compiled.strata = merged_strata;
    uni_locy::attach_binding_plans(compiled)
}

/// Refuses `compiled` when `params` lacks a parameter it needs, naming every
/// missing one ([`crate::api::impl_query::check_parameters`]).
///
/// `program_parameters` are those the program's own text references, in
/// order of first appearance. `compiled` has the registered rules merged
/// ([`merge_registered_rules`]), and a registered rule's parameters are not in
/// the program's text, so each merged rule's are added after them, in
/// stratum order. Checked before evaluation: a registered rule's parameter
/// used to surface only when its clause first evaluated it, naming that one
/// parameter alone.
///
/// # Errors
///
/// `UniError::ParameterMissing` with every missing name.
pub(crate) fn check_program_parameters(
    program_parameters: &[String],
    compiled: &CompiledProgram,
    params: &HashMap<String, Value>,
) -> Result<()> {
    let mut names: Vec<String> = program_parameters.to_vec();
    for name in compiled
        .strata
        .iter()
        .flat_map(|s| &s.rules)
        .flat_map(|r| &r.parameters)
    {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    crate::api::impl_query::check_parameters(&names, |name| params.contains_key(name))
}

/// Rebuilds a fresh registry by recompiling each source in order.
///
/// The returned registry is a pure function of `sources`: rules, strata, and
/// per-source `rule_names` are recomputed from scratch, so strata ids stay
/// dense (no orphaned strata accumulate across re-registrations) and a stale
/// `rule_names` loaded from disk is corrected. `rule_names` on the input is
/// ignored.
///
/// # Errors
///
/// Returns a parse or compile error (as [`UniError`]) for the first source
/// that no longer parses or compiles.
pub(crate) fn rebuild_registry_from_sources(
    sources: &[crate::api::locy_rule_catalog::RegisteredSource],
    plugins: &uni_query::PluginContext,
) -> Result<LocyRuleRegistry> {
    rebuild_registry_reporting_source(sources, plugins).map_err(|failed| failed.error)
}

/// A source that failed to recompile during a registry rebuild.
pub(crate) struct FailedSource {
    /// The rules the failing source defined when it was registered.
    pub(crate) rule_names: Vec<String>,
    /// Its parse or compile error.
    pub(crate) error: UniError,
}

/// [`rebuild_registry_from_sources`], naming the rules of the source that
/// failed, so a caller that removed a source can say which rules needed it.
pub(crate) fn rebuild_registry_reporting_source(
    sources: &[crate::api::locy_rule_catalog::RegisteredSource],
    plugins: &uni_query::PluginContext,
) -> std::result::Result<LocyRuleRegistry, Box<FailedSource>> {
    let oracle = |name: &str| plugins.locy_monotonicity(name);
    let direction = |name: &str| plugins.locy_direction(name);
    let aggregate = |name: &str| plugins.is_plugin_aggregate(name);
    let config = registration_config();
    let mut registry = LocyRuleRegistry::default();
    for src in sources {
        let failed = |error: UniError| {
            Box::new(FailedSource {
                rule_names: src.rule_names.clone(),
                error,
            })
        };
        let external_names: Vec<String> = registry.rules.keys().cloned().collect();
        // A source may `USE` a module an earlier source declared, so it
        // compiles against the modules recorded so far.
        let (compiled, module) = deep_stack::run(stack_for_locy(&src.source), || {
            let ast = uni_cypher::parse_locy(&src.source).map_err(map_parse_error)?;
            let compiled = uni_locy::compile_with_oracles_and_config(
                &ast,
                &registry.modules,
                &external_names,
                &config,
                &oracle,
                &direction,
                &aggregate,
            )
            .map_err(map_compile_error)?;
            Ok::<_, UniError>((compiled, declared_module(&ast)))
        })
        .map_err(failed)?;
        let base_id = registry.strata.len();
        let mut this_names: Vec<String> = Vec::with_capacity(compiled.rule_catalog.len());
        for (name, rule) in compiled.rule_catalog {
            this_names.push(name.clone());
            registry.rules.insert(name, rule);
        }
        registry.record_module(module.as_deref(), &this_names);
        for mut stratum in compiled.strata {
            stratum.id += base_id;
            stratum.depends_on = stratum.depends_on.iter().map(|d| base_id + d).collect();
            registry.strata.push(stratum);
        }
        this_names.sort();
        registry
            .sources
            .push(crate::api::locy_rule_catalog::RegisteredSource {
                source: src.source.clone(),
                rule_names: this_names,
            });
    }
    Ok(registry)
}

/// Rebuilds a registry from persisted sources at database-open time.
///
/// With `skip_invalid` false, a single non-compiling source fails the open
/// with guidance naming the offending rules. With `skip_invalid` true, each
/// failing source is skipped with a warning and retained in the catalog file
/// (the file is not rewritten on load), so a fixed binary can recover it.
///
/// # Errors
///
/// Returns [`UniError::Internal`] when `skip_invalid` is false and any
/// persisted source no longer compiles.
pub(crate) fn build_locy_registry_from_persisted(
    sources: &[crate::api::locy_rule_catalog::RegisteredSource],
    skip_invalid: bool,
    plugins: &uni_query::PluginContext,
) -> Result<LocyRuleRegistry> {
    if !skip_invalid {
        return rebuild_registry_from_sources(sources, plugins).map_err(|e| {
            UniError::Internal(anyhow::anyhow!(
                "a persisted Locy rule in catalog/locy_rules.json no longer compiles: {e}. \
                 Re-register the rule, or open with skip_invalid_locy_rules(true) to skip it."
            ))
        });
    }

    // Recompile incrementally, dropping (and warning about) any source that
    // no longer compiles. Later sources may depend on earlier ones, so a
    // skipped source can cascade — that is the intended behavior.
    let mut good: Vec<crate::api::locy_rule_catalog::RegisteredSource> = Vec::new();
    for src in sources {
        let mut trial = good.clone();
        trial.push(src.clone());
        match rebuild_registry_from_sources(&trial, plugins) {
            Ok(_) => good.push(src.clone()),
            Err(e) => {
                tracing::warn!(
                    rules = ?src.rule_names,
                    error = %e,
                    "skipping persisted Locy rule source that no longer compiles \
                     (skip_invalid_locy_rules); it is retained in catalog/locy_rules.json"
                );
            }
        }
    }
    rebuild_registry_from_sources(&good, plugins)
}

/// Registers a Locy program into a registry in memory.
///
/// For the registries nothing persists; see [`with_registered_program`] for
/// the rest.
///
/// # Errors
///
/// Returns a parse or compile error if `program` is invalid.
pub(crate) fn register_rules_on_registry(
    registry_lock: &std::sync::RwLock<LocyRuleRegistry>,
    program: &str,
    plugins: &uni_query::PluginContext,
) -> Result<()> {
    // Held from the read to the assignment, so concurrent changes cannot lose
    // one another.
    let mut registry = registry_lock.write().unwrap();
    if let Some(next) = with_registered_program(&registry, program, plugins)? {
        *registry = next;
    }
    Ok(())
}

/// The registry that `registry` becomes with `program` registered.
///
/// `None` if it has exactly that source already. Otherwise the program is
/// appended and everything is rebuilt from the sources, so a caller can store
/// the result before it becomes the registry.
///
/// Shared logic used by the [`RuleRegistry`](crate::RuleRegistry) facade and
/// [`SessionTemplate`](crate::SessionTemplate). Performs no I/O.
///
/// # Errors
///
/// Returns a parse or compile error if `program` is invalid.
pub(crate) fn with_registered_program(
    registry: &LocyRuleRegistry,
    program: &str,
    plugins: &uni_query::PluginContext,
) -> Result<Option<LocyRuleRegistry>> {
    if registry.sources.iter().any(|s| s.source == program) {
        return Ok(None);
    }
    let existing = registry.sources.clone();

    // Discover the rule names this program defines so that any prior source
    // defining them is superseded — the last registration of a name wins, and
    // each name is owned by exactly one source (keeping `remove` unambiguous).
    let new_names = compile_defined_names(program, &existing, &registry.modules, plugins)?;

    let mut kept: Vec<crate::api::locy_rule_catalog::RegisteredSource> =
        Vec::with_capacity(existing.len() + 1);
    for src in existing {
        let overlap = src
            .rule_names
            .iter()
            .filter(|n| new_names.contains(n))
            .count();
        if overlap == 0 {
            kept.push(src);
        } else if overlap != src.rule_names.len() {
            // Partial redefinition: the prior source defines names that are not
            // being redefined, so silently dropping it would lose them.
            let orphaned: Vec<&String> = src
                .rule_names
                .iter()
                .filter(|n| !new_names.contains(n))
                .collect();
            return Err(UniError::Query {
                message: format!(
                    "cannot redefine rule(s) {new_names:?}: their existing source program also \
                     defines {orphaned:?}. Clear the registry and re-register single-rule \
                     programs."
                ),
                query: None,
            });
        }
        // Fully superseded sources are dropped.
    }
    kept.push(crate::api::locy_rule_catalog::RegisteredSource {
        source: program.to_string(),
        rule_names: new_names,
    });

    rebuild_registry_from_sources(&kept, plugins).map(Some)
}

/// Compiles `program` only to discover the rule names it defines.
///
/// Existing rule names are supplied as external context so references to
/// already-registered rules resolve; the returned names are exactly the rules
/// this program defines (its compiled rule catalog).
///
/// # Errors
///
/// Returns a parse or compile error if `program` is invalid.
fn compile_defined_names(
    program: &str,
    existing: &[crate::api::locy_rule_catalog::RegisteredSource],
    modules: &HashMap<String, Vec<String>>,
    plugins: &uni_query::PluginContext,
) -> Result<Vec<String>> {
    let external: Vec<String> = existing
        .iter()
        .flat_map(|s| s.rule_names.iter().cloned())
        .collect();
    let oracle = |name: &str| plugins.locy_monotonicity(name);
    let direction = |name: &str| plugins.locy_direction(name);
    let aggregate = |name: &str| plugins.is_plugin_aggregate(name);
    deep_stack::run(stack_for_locy(program), || {
        let ast = uni_cypher::parse_locy(program).map_err(map_parse_error)?;
        let compiled = uni_locy::compile_with_oracles_and_config(
            &ast,
            modules,
            &external,
            &registration_config(),
            &oracle,
            &direction,
            &aggregate,
        )
        .map_err(map_compile_error)?;
        let mut names: Vec<String> = compiled.rule_catalog.keys().cloned().collect();
        names.sort();
        Ok(names)
    })
}

/// Returns an invocation hint when `program` is a bare registered rule name.
///
/// A common mistake is to invoke a registered rule by passing its bare name
/// to `locy()`, which fails to parse. When the failed program is a lone
/// identifier matching a registered rule, this produces a hint pointing at
/// the `QUERY <name> … RETURN …` goal-query form. Returns `None` otherwise.
fn bare_rule_hint(program: &str, registry: &std::sync::RwLock<LocyRuleRegistry>) -> Option<String> {
    let trimmed = program.trim();
    let is_bare_ident = !trimmed.is_empty()
        && trimmed
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !is_bare_ident {
        return None;
    }
    let registry = registry.read().ok()?;
    if registry.rules.contains_key(trimmed) {
        return Some(format!(
            "Hint: '{trimmed}' is a registered Locy rule — invoke it with a goal query, \
             e.g. `QUERY {trimmed} [WHERE …] [RETURN …]`"
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    if let Some(actual) = registry
        .rules
        .keys()
        .find(|k| k.to_ascii_lowercase() == lower)
    {
        return Some(format!(
            "Hint: did you mean the registered Locy rule '{actual}'? Invoke it with a goal \
             query, e.g. `QUERY {actual} [WHERE …] [RETURN …]`"
        ));
    }
    None
}

/// The error of a program that could not be planned; reaching a limit of the
/// statement stays that error.
fn plan_build_error(e: impl std::fmt::Display + Send + Sync + 'static) -> UniError {
    match uni_query::typed_error::recover(&e) {
        Some(
            limit @ (UniError::Timeout { .. }
            | UniError::Cancelled
            | UniError::MemoryLimitExceeded { .. }),
        ) => limit,
        _ => UniError::Query {
            message: format!("LocyPlanBuildError: {e:#}"),
            query: None,
        },
    }
}

/// Engine for evaluating Locy programs against a real database.
pub struct LocyEngine<'a> {
    pub(crate) db: &'a crate::api::UniInner,
    /// When set, the engine routes reads/writes through this private L0 buffer
    /// (commit-time serialization for transactions).
    pub(crate) tx_l0_override: Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
    /// Ephemeral L0 buffer for Locy evaluation scope.
    /// Session path: ephemeral per-locy() buffer (DERIVE writes here, discarded on return).
    /// Transaction path: same as tx_l0 (DERIVE auto-applies).
    /// ASSUME/ABDUCE fork from here via fork_l0/restore_l0.
    pub(crate) locy_l0: Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
    /// The ids reserved for the transaction this evaluation runs in, which its
    /// write commands draw from as the transaction's statements do. `None` at
    /// session level.
    pub(crate) id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
    /// The registered rules a program is compiled with: the session's or the
    /// transaction's.
    pub(crate) rules: &'a std::sync::RwLock<LocyRuleRegistry>,
    /// Told once a policy has allowed the program, before anything of it runs.
    /// `None` for an internal evaluation, which is part of an observed one.
    pub(crate) observation: Option<&'a ProgramObservation>,
    /// When true, DERIVE commands collect ASTs + data instead of executing.
    /// Session-level evaluation sets this to true; transaction-level sets false.
    pub(crate) collect_derive: bool,
    /// Execution counters for this evaluation, shared by every `Executor` it
    /// builds.
    ///
    /// Owned here rather than per-executor because the ASSUME/ABDUCE path
    /// re-enters through `re_evaluate_strata` with a second executor: if each
    /// kept its own set, only one could be harvested and the other's scans would
    /// vanish. A vanished count is indistinguishable from work that never
    /// happened, which is the whole failure being fixed.
    pub(crate) counters: Arc<uni_store::QueryCounters>,
    /// The evaluation's memory pool, shared like `counters` by every executor
    /// the evaluation builds (its re-entries included), so the evaluation
    /// draws on one `max_memory` budget rather than one per executor.
    pub(crate) statement_memory: uni_query::query::executor::core::StatementMemory,
    /// The transaction's pinned read snapshot (Components C1 + C2), when
    /// evaluating inside a read-write transaction under SSI. Installed on
    /// the executor so Locy clause bodies read the frozen L0 generations and
    /// the version-pinned L1 view instead of live state. `None` at session
    /// level or with SSI disabled (live reads — a safe no-op downstream).
    pub(crate) read_snapshot: Option<uni_store::runtime::SnapshotView>,
    /// Cancellation scope for every Cypher statement this evaluation runs.
    ///
    /// Carries the enclosing session/transaction scope plus any per-call token
    /// set via `LocyBuilder::cancellation_token`. Before this existed the
    /// builder's setter wrote a field nothing ever read, so a caller that
    /// cancelled a Locy query — which the Python bindings expose and call —
    /// observed it run to completion.
    pub(crate) cancel: crate::api::impl_query::CancelScope,
    /// Per-evaluation override for the DataFusion memory pool bound.
    ///
    /// Locy already runs through `create_datafusion_planner`, so it has always
    /// been bounded by the database-level `max_query_memory`. What it lacked
    /// was the per-call knob `query_with(..).max_memory(..)` gives Cypher — the
    /// builder had no way to raise or lower the bound for one program
    /// (issue #284). `None` keeps the database setting.
    pub(crate) max_memory: Option<usize>,
    /// The caller's plugin context: the registries the program is compiled
    /// against and its statements resolve plugins in (the session's first,
    /// then the instance's), and who the program runs for, authorized
    /// against the `AuthzPolicy` chain before it runs
    /// ([`crate::api::locy_authz`]). A `None` principal is the anonymous one,
    /// as for Cypher.
    pub(crate) plugins: uni_query::PluginContext,
    /// A handle on the database `db` is, for the work a result does after the
    /// evaluation returned: deriving the rules [`GoalDirected::Auto`] left
    /// out ([`SnapshotMaterializer`]). Weak, so a result kept around does
    /// not keep the database open. `None` where the evaluation's state cannot
    /// outlive the call (a transaction, an internal re-entry), and `Auto`
    /// then evaluates in full.
    ///
    /// [`GoalDirected::Auto`]: uni_locy::GoalDirected::Auto
    pub(crate) handle: Option<std::sync::Weak<crate::api::UniInner>>,
}

impl LocyEngine<'_> {
    /// The database config with this evaluation's overrides applied, as handed
    /// to the executor that runs the program's Cypher clauses.
    ///
    /// Two things ride on it. `create_datafusion_planner` turns
    /// `max_query_memory` into the pool that bounds every operator, so
    /// overriding it is what gives the Locy builder the same per-call bound
    /// Cypher has had.
    ///
    /// And `query_timeout` is what `Executor::get_context` turns into the
    /// deadline every operator checks. This used to be the database setting
    /// alone, so `locy_with(..).timeout(2s)` had no representation in any
    /// operator check at all: the Locy budget was consulted only between
    /// strata and between fixpoint iterations, and a program
    /// that crossed none of those boundaries ran to completion and reported
    /// nothing (issue #283).
    ///
    /// An explicit Locy timeout *replaces* the database value, as
    /// `query_with(..).timeout(..)` does for Cypher. It used to be combined
    /// with `min`, because `LocyConfig::timeout` was a plain 300s default that
    /// could not be told apart from a value the caller asked for, and
    /// overriding with it unconditionally would have loosened the deadline for
    /// anyone who never set one. `min` bought that safety by silently
    /// discarding every explicit timeout above the database's 30s (#289). With
    /// the field an `Option`, an unset timeout keeps the `min` against
    /// [`LocyConfig::DEFAULT_TIMEOUT`] and a set one is honoured as given.
    fn executor_config(&self, locy: &LocyConfig) -> uni_common::UniConfig {
        let mut config = self.db.config.clone();
        if let Some(bytes) = self.max_memory {
            config.max_query_memory = bytes;
        }
        config.query_timeout = match locy.timeout {
            Some(explicit) => explicit,
            None => config.query_timeout.min(LocyConfig::DEFAULT_TIMEOUT),
        };
        config
    }
}

impl<'a> LocyEngine<'a> {
    /// The engine of a program that owns its evaluation: it collects what the
    /// program derives and writes, and has no limits of its own.
    pub(crate) fn new(
        db: &'a crate::api::UniInner,
        rules: &'a std::sync::RwLock<LocyRuleRegistry>,
        cancel: crate::api::impl_query::CancelScope,
        plugins: uni_query::PluginContext,
    ) -> Self {
        Self {
            db,
            tx_l0_override: None,
            locy_l0: None,
            id_reservoir: None,
            rules,
            observation: None,
            collect_derive: true,
            counters: Arc::new(uni_store::QueryCounters::new()),
            statement_memory: Default::default(),
            read_snapshot: None,
            cancel,
            max_memory: None,
            plugins,
            handle: None,
        }
    }

    /// The engine of a program run on a session of `db`. Rules it left out can
    /// be derived after it returned.
    pub(crate) fn on_session(
        db: &'a Arc<crate::api::UniInner>,
        rules: &'a std::sync::RwLock<LocyRuleRegistry>,
        cancel: crate::api::impl_query::CancelScope,
        plugins: uni_query::PluginContext,
    ) -> Self {
        Self {
            handle: Some(Arc::downgrade(db)),
            ..Self::new(db, rules, cancel, plugins)
        }
    }

    /// The engine of a program run in the transaction `tx` is the view of,
    /// which its derivations and writes land in. The transaction's state
    /// cannot be held past the call, so it has no `handle`.
    pub(crate) fn in_transaction(
        db: &'a crate::api::UniInner,
        tx: TxView,
        rules: &'a std::sync::RwLock<LocyRuleRegistry>,
        cancel: crate::api::impl_query::CancelScope,
        plugins: uni_query::PluginContext,
    ) -> Self {
        Self {
            tx_l0_override: Some(Arc::clone(&tx.l0)),
            locy_l0: Some(tx.l0),
            id_reservoir: tx.id_reservoir,
            read_snapshot: tx.snapshot,
            collect_derive: false,
            ..Self::new(db, rules, cancel, plugins)
        }
    }

    /// This engine, telling `observation` once its program is allowed.
    pub(crate) fn observed_by(mut self, observation: &'a ProgramObservation) -> Self {
        self.observation = Some(observation);
        self
    }

    /// The executor of a run of the program's strata: on the evaluation's
    /// counters and memory, over its buffer and `snapshot`.
    ///
    /// Clause bodies then read the transaction's own writes and the snapshot
    /// the rest of it reads, and are recorded in its read set, which commit
    /// validates.
    fn program_executor(
        &self,
        config: uni_common::UniConfig,
        env: &Arc<uni_query::PlannerEnv>,
        snapshot: &Option<uni_store::runtime::SnapshotView>,
    ) -> uni_query::Executor {
        let mut executor = self.db.statement_executor(config, env);
        executor.set_counters(self.counters.clone());
        executor.set_statement_memory(self.statement_memory.clone());
        match &self.tx_l0_override {
            Some(l0) => TxView {
                l0: Arc::clone(l0),
                id_reservoir: self.id_reservoir.clone(),
                snapshot: snapshot.clone(),
            }
            .install(&mut executor),
            None => executor.set_read_snapshot(snapshot.clone()),
        }
        executor
    }

    /// Parse and compile a Locy program without executing it.
    ///
    /// If the session's rule registry contains pre-compiled rules, their names
    /// are passed to the compiler so that IS-ref and QUERY references to
    /// registered rules are accepted during validation.
    pub fn compile_only(&self, program: &str) -> Result<CompiledProgram> {
        self.compile_only_with_config(program, &LocyConfig::default())
    }

    /// Compile a Locy program (without registering) under an explicit
    /// [`LocyConfig`], so `neural_predicates_preview` gates fire on the
    /// transaction/evaluate path. A bare `compile_only` dropped the config, so
    /// preview-only programs failed to compile there.
    pub fn compile_only_with_config(
        &self,
        program: &str,
        config: &LocyConfig,
    ) -> Result<CompiledProgram> {
        deep_stack::run(stack_for_locy(program), || {
            self.compile_with_parameters(program, config)
                .map(|(compiled, _)| compiled)
        })
    }

    /// [`Self::compile_only_with_config`], also returning every parameter
    /// the program's text references, in order of first appearance, for
    /// [`check_program_parameters`] once registered rules are merged.
    fn compile_with_parameters(
        &self,
        program: &str,
        config: &LocyConfig,
    ) -> Result<(CompiledProgram, Vec<String>)> {
        let (ast, parameters) = uni_cypher::parse_locy_with_parameters(program).map_err(|e| {
            let mut err = map_parse_error(e);
            if let (UniError::Parse { message, .. }, Some(hint)) =
                (&mut err, bare_rule_hint(program, self.rules))
            {
                message.push('\n');
                message.push_str(&hint);
            }
            err
        })?;
        let registry = self.rules.read().unwrap();
        let external_names: Vec<String> = registry.rules.keys().cloned().collect();
        let modules = registry.modules.clone();
        drop(registry);
        let oracle = |name: &str| self.plugins.locy_monotonicity(name);
        let direction = |name: &str| self.plugins.locy_direction(name);
        let aggregate = |name: &str| self.plugins.is_plugin_aggregate(name);
        let compiled = uni_locy::compile_with_oracles_and_config(
            &ast,
            &modules,
            &external_names,
            config,
            &oracle,
            &direction,
            &aggregate,
        )
        .map_err(map_compile_error)?;
        Ok((compiled, parameters))
    }

    /// Compile and register a Locy program's rules for reuse.
    ///
    /// Rules registered here persist within the database session and are
    /// automatically merged into subsequent `evaluate()` calls, so notebooks
    /// can define rules once and run QUERY, EXPLAIN, ASSUME, ABDUCE without
    /// redeclaring the full rule set each time.
    pub fn register(&self, program: &str) -> Result<()> {
        let compiled = self.compile_only(program)?;
        let module = deep_stack::run(stack_for_locy(program), || {
            uni_cypher::parse_locy(program)
                .map_err(map_parse_error)
                .map(|ast| declared_module(&ast))
        })?;
        let mut registry = self.db.locy_rule_registry.write().unwrap();
        let names: Vec<String> = compiled.rule_catalog.keys().cloned().collect();
        registry.record_module(module.as_deref(), &names);
        for (name, rule) in compiled.rule_catalog {
            registry.rules.insert(name, rule);
        }
        // Merge strata, assigning new IDs to avoid collisions.
        let base_id = registry.strata.len();
        for mut stratum in compiled.strata {
            stratum.id += base_id;
            stratum.depends_on = stratum.depends_on.iter().map(|d| base_id + d).collect();
            registry.strata.push(stratum);
        }
        Ok(())
    }

    /// Clear all registered Locy rules from the session.
    pub fn clear_registry(&self) {
        let mut registry = self.db.locy_rule_registry.write().unwrap();
        registry.rules.clear();
        registry.strata.clear();
        registry.modules.clear();
    }

    /// Parse, compile, and evaluate a Locy program with default config.
    pub async fn evaluate(&self, program: &str) -> Result<LocyResult> {
        self.evaluate_with_config(program, &LocyConfig::default())
            .await
    }

    /// Start building a Locy evaluation with fluent parameter binding.
    ///
    /// Mirrors `db.query_with(cypher).param(…).fetch_all()` for Cypher.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use uni_db::Uni;
    /// # async fn example(db: &Uni) -> uni_db::Result<()> {
    /// let result = db.session()
    ///     .locy_with("CREATE RULE ep AS MATCH (e:Episode) WHERE e.agent_id = $aid YIELD KEY e")
    ///     .param("aid", "agent-123")
    ///     .run()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn evaluate_with(&self, program: &str) -> crate::api::locy_builder::InnerLocyBuilder<'_> {
        crate::api::locy_builder::InnerLocyBuilder::new(self.db, program)
    }

    /// Convenience wrapper for EXPLAIN RULE commands.
    pub async fn explain(&self, program: &str) -> Result<LocyResult> {
        self.evaluate(program).await
    }

    /// Parse, compile, and evaluate a Locy program with custom config.
    ///
    /// If rules were previously registered via `register()`, they are
    /// automatically merged into the compiled program before execution.
    pub async fn evaluate_with_config(
        &self,
        program: &str,
        config: &LocyConfig,
    ) -> Result<LocyResult> {
        self.evaluate_with_config_capturing(program, config, None)
            .await
    }

    /// Like [`Self::evaluate_with_config`], but optionally captures a structured
    /// execution profile into `profile_capture` (the `profile()` builder path).
    pub(crate) async fn evaluate_with_config_capturing(
        &self,
        program: &str,
        config: &LocyConfig,
        profile_capture: Option<&Arc<std::sync::Mutex<Option<uni_query::LocyExecProfile>>>>,
    ) -> Result<LocyResult> {
        let stack = self.stack_for(program);
        run_program(stack, &config.params, self.limits(config), async {
            let (mut compiled, parameters) = self.compile_with_parameters(program, config)?;

            // Merge registered rules into the compiled program.
            merge_registered_rules(&mut compiled, &self.rules.read().unwrap())
                .map_err(map_compile_error)?;
            // After compiling and merging, so a program invalid for another
            // reason reports that; the merged rules' parameters count too.
            check_program_parameters(&parameters, &compiled, &config.params)?;

            self.evaluate_compiled_capturing_on_stack(compiled, program, config, profile_capture)
                .await
        })
        .await
    }

    /// The extra stack `program` needs with the registered rules merged.
    fn stack_for(&self, program: &str) -> usize {
        stack_for_locy(program).max(self.rules.read().unwrap().stack())
    }

    /// The limits a program starting now is held to.
    fn limits(&self, config: &LocyConfig) -> Arc<uni_common::statement_limits::StatementLimits> {
        program_limits(
            config.effective_timeout(),
            self.max_memory.unwrap_or(self.db.config.max_query_memory),
            &self.cancel,
        )
    }

    /// The mode a registered procedure is declared with, by name, as the
    /// session in scope sees it (its own registry, then the instance one).
    fn registered_procedure_mode(
        &self,
        name: &str,
    ) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
        self.plugins.procedure_mode(name)
    }

    /// Evaluate an already-compiled Locy program with custom config.
    ///
    /// This is the core execution path: it takes a `CompiledProgram` (with any
    /// registry merges already applied) and runs it through planning, execution,
    /// and command dispatch. `program` is the source text it was compiled
    /// from, the resource path its authorization names.
    pub async fn evaluate_compiled_with_config(
        &self,
        compiled: CompiledProgram,
        program: &str,
        config: &LocyConfig,
    ) -> Result<LocyResult> {
        self.evaluate_compiled_capturing(compiled, program, config, None)
            .await
    }

    /// Like [`Self::evaluate_compiled_with_config`], but optionally captures a
    /// structured execution profile.
    ///
    /// When `profile_capture` is `Some`, the `LocyProgramExec` is run with
    /// profiling enabled and the resulting [`uni_query::LocyExecProfile`] is
    /// stored into the slot for the caller (the `profile()` builder path) to
    /// read. `None` → zero profiling overhead.
    /// Evaluate a compiled program, racing the whole evaluation against the
    /// cancellation scope.
    ///
    /// The guard has to be here rather than deeper: the fixpoint runtime has no
    /// cooperative cancellation check of its own, and a rule body evaluates
    /// through the native/DataFusion stratum path without ever reaching
    /// a Cypher statement. Guarding only the Cypher statements
    /// Locy dispatches therefore left the common case — a long-running
    /// fixpoint — completely unguarded. This mirrors how the Cypher terminals
    /// enforce cancellation: race the execution, do not rely on the inner
    /// layers to poll a token.
    ///
    /// Every entry point that runs a program reaches here, so this is where
    /// the program is authorized: before anything of it runs, for the
    /// engine's principal, with `program` (its source text) as the resource
    /// path. The before hooks run right after.
    pub(crate) async fn evaluate_compiled_capturing(
        &self,
        compiled: CompiledProgram,
        program: &str,
        config: &LocyConfig,
        profile_capture: Option<&Arc<std::sync::Mutex<Option<uni_query::LocyExecProfile>>>>,
    ) -> Result<LocyResult> {
        run_program(
            self.stack_for(program),
            &config.params,
            self.limits(config),
            self.evaluate_compiled_capturing_on_stack(compiled, program, config, profile_capture),
        )
        .await
    }

    /// [`Self::evaluate_compiled_capturing`], with the stack the statement needs.
    async fn evaluate_compiled_capturing_on_stack(
        &self,
        compiled: CompiledProgram,
        program: &str,
        config: &LocyConfig,
        profile_capture: Option<&Arc<std::sync::Mutex<Option<uni_query::LocyExecProfile>>>>,
    ) -> Result<LocyResult> {
        let allowed = crate::api::locy_authz::authorize_locy_program(
            self.db,
            &self.plugins,
            program,
            &compiled,
        );
        match self.observation {
            Some(observation) => observation.begin(program, &config.params, allowed)?,
            None => allowed?,
        }
        // A read-only handle picks up newer flushes, as a Cypher query does.
        self.db.storage.refresh_read_cut().await;
        self.cancel.begin_execution(program)?;
        // One state of the store for the whole program, which reads it stratum
        // by stratum: the transaction's, or the one that is served now.
        let seen = self.state_seen();
        let fixed = self.tx_l0_override.is_some() || self.db.storage.history_seen().is_some();
        let seen = if fixed || seen.check().is_ok() {
            seen.check()?;
            seen
        } else {
            let timeout = config.effective_timeout();
            let settled = self.db.storage.store_states().settled();
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(UniError::Cancelled),
                settled = tokio::time::timeout(timeout, settled) => {
                    settled.map_err(|_| query_timed_out_error(timeout))??
                }
            }
        };
        // A caller's node is the caller's claim about one: a map from here on.
        let config = &LocyConfig {
            params: crate::api::statement::detached_params(config.params.clone()),
            ..config.clone()
        };
        let done = tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(UniError::Cancelled),
            res = self.evaluate_compiled_capturing_inner(compiled, config, profile_capture) => res,
        };
        whole(&seen, done)
    }

    /// The state of the store this evaluation reads: that of its buffer, that a
    /// view of an earlier manifest was made in, or the one that is served now.
    fn state_seen(&self) -> SeenState {
        let of_buffer = self.tx_l0_override.as_ref();
        of_buffer
            .and_then(|l0| l0.read().state_seen.clone())
            .or_else(|| self.db.storage.history_seen().cloned())
            .unwrap_or_else(|| self.db.storage.store_states().seen())
    }

    async fn evaluate_compiled_capturing_inner(
        &self,
        compiled: CompiledProgram,
        config: &LocyConfig,
        profile_capture: Option<&Arc<std::sync::Mutex<Option<uni_query::LocyExecProfile>>>>,
    ) -> Result<LocyResult> {
        // A session-level evaluation (it collects DERIVE output rather than
        // writing) runs its commands against an ephemeral overlay, discarded
        // on return: a write command lands there, so later commands see it
        // and the shared graph does not. Every collecting entry point gets
        // one here, not only those that build it themselves: without it a
        // prepared program's DERIVE was invisible to its later commands, its
        // ASSUME failed to fork, and its Cypher write went straight to the
        // shared graph.
        refuse_undeferrable_procedures(
            &compiled.commands,
            self.collect_derive,
            false,
            |name| self.registered_procedure_mode(name),
            |name| crate::api::plugins::procedure_side_effects(&self.plugins, name),
        )?;
        // A declared `CALIBRATION <method>` promises calibrated
        // probabilities: refuse before anything runs when the registered
        // classifier does not carry that calibrator. Every evaluation (the
        // session, transaction, prepared and lazy-derive paths) passes here,
        // and ASSUME bodies and re-derivations run under this config.
        uni_locy::check_declared_calibrations(&compiled, &config.classifier_registry)
            .map_err(calibration_contract_error)?;
        if self.collect_derive
            && self.locy_l0.is_none()
            && let Some(writer) = self.db.writer.as_ref()
        {
            let overlay = writer.create_transaction_l0();
            let scoped = LocyEngine {
                tx_l0_override: Some(Arc::clone(&overlay)),
                locy_l0: Some(overlay),
                counters: Arc::clone(&self.counters),
                statement_memory: self.statement_memory.clone(),
                read_snapshot: self.read_snapshot.clone(),
                max_memory: self.max_memory,
                handle: self.handle.clone(),
                ..LocyEngine::new(
                    self.db,
                    self.rules,
                    self.cancel.clone(),
                    self.plugins.clone(),
                )
            };
            return Box::pin(scoped.evaluate_compiled_capturing_inner(
                compiled,
                config,
                profile_capture,
            ))
            .await;
        }
        let start = Instant::now();

        // Goal-directed (magic-sets) rewrite of qualifying QUERY commands
        // (uni_locy::magic). Under `Auto` the rules it leaves out are derived
        // later, on first access to the result's facts, against the snapshot
        // this evaluation reads — so that snapshot is pinned here and the
        // whole evaluation reads it. Where that cannot give exactly the facts
        // full evaluation gives, `Auto` evaluates in full.
        let (mode, lazy_capable) = match config.goal_directed {
            uni_locy::GoalDirected::Auto => {
                let capable = self.collect_derive
                    && self.handle.is_some()
                    && uni_locy::magic::auto_fallback(&compiled).is_none();
                if capable {
                    (uni_locy::GoalDirected::Auto, true)
                } else {
                    (uni_locy::GoalDirected::Off, false)
                }
            }
            other => (other, false),
        };
        // The program as compiled, when the rewrite may prune: to name the
        // pruned rules (and, under `Auto`, to derive them later).
        let original = matches!(
            mode,
            uni_locy::GoalDirected::On | uni_locy::GoalDirected::Auto
        )
        .then(|| compiled.clone());
        let (compiled, goal_report) =
            uni_locy::magic::rewrite_goal_directed(compiled, mode, &config.params);
        // Evaluation detail names generated rules; reports use the program's.
        let generated_origins = goal_report.generated_rule_origins();
        let left_out: Vec<String> = match &original {
            Some(original) => {
                let evaluated: HashSet<&str> = compiled
                    .strata
                    .iter()
                    .flat_map(|s| s.rules.iter().map(|r| r.name.as_str()))
                    .collect();
                let mut out: Vec<String> = original
                    .strata
                    .iter()
                    .flat_map(|s| s.rules.iter().map(|r| r.name.clone()))
                    .filter(|name| !evaluated.contains(name.as_str()))
                    .collect();
                out.sort();
                out.dedup();
                out
            }
            None => Vec::new(),
        };
        // The left-out rules whose facts the result still owes: derived on
        // first read, unless `returned_rules` leaves them out.
        let promised: Vec<String> = left_out
            .iter()
            .filter(|rule| config.returned_rules.includes(rule))
            .cloned()
            .collect();
        // The snapshot every read of this evaluation (and of the promised
        // rules' later derivation) sees. A database without a writer cannot
        // change, and needs none.
        let read_snapshot = if !lazy_capable || promised.is_empty() || self.read_snapshot.is_some()
        {
            self.read_snapshot.clone()
        } else {
            self.db.writer.as_ref().map(|writer| {
                let mut snap = writer.l0_manager.pin_snapshot();
                snap.pin_storage(&self.db.storage);
                snap
            })
        };

        // Capture current version for staleness detection in DerivedFactSet
        let evaluated_at_version = if self.collect_derive {
            if let Some(writer) = self.db.writer.as_ref() {
                writer.l0_manager.get_current().read().current_version
            } else {
                0
            }
        } else {
            0
        };

        // 1. Build logical plan. Timed for `QueryMetrics::plan_time`: this
        // plans every stratum's clause bodies up front, and was the one
        // planning step a Locy result did not report.
        let plan_start = Instant::now();
        // The program's planning environment: the handle's catalog providers
        // and statistics, with the program's parameters bound. The executor
        // below and every clause body planned during the run use it too.
        let env = Arc::new(
            self.db
                .planner_env(uni_query::ParamBinding::bound(config.params.clone()), false),
        );
        let query_planner = env.planner();
        let semiring_kind = config
            .resolve()
            .map_err(|e| UniError::Query {
                message: format!("LocyConfigError: {e}"),
                query: None,
            })?
            .kind;
        let classifier_cache = config.classifier_cache.clone().or_else(|| {
            Some(std::sync::Arc::new(uni_locy::ModelInvocationCache::new(
                config.classifier_cache_max,
            )))
        });
        let classifier_provenance_store = config
            .classifier_provenance_store
            .clone()
            .or_else(|| Some(std::sync::Arc::new(uni_locy::NeuralProvenanceStore::new())));
        // A run with a provenance tracker (step 4) plans the transient
        // provenance and lineage columns too.
        let build_plan = |provenance: bool| {
            uni_query::query::locy_planner::LocyPlanBuilder::new(&query_planner)
                .with_provenance(provenance)
                .build_program_plan_with_full_neural(
                    &compiled,
                    config.max_iterations,
                    config.effective_timeout(),
                    config.max_derived_bytes,
                    config.deterministic_best_by,
                    config.strict_probability_domain,
                    config.probability_epsilon,
                    semiring_kind.is_exact(),
                    config.max_bdd_variables,
                    config.top_k_proofs,
                    semiring_kind,
                    std::sync::Arc::new(config.classifier_registry.clone()),
                    classifier_cache.clone(),
                    classifier_provenance_store.clone(),
                )
                .map_err(plan_build_error)
        };
        // What the run records. Derivations (annotations) are read only by an
        // `EXPLAIN RULE` of this program, and kept for top-k proof retention.
        // Lineage is analysed for a probabilistic fold, but under default
        // inference the analysis can change or report nothing unless some
        // fact can share a proof, which the plan shows: such a program runs
        // without a tracker, as a program with no fold does. Exact and top-k
        // inference correct the facts of a rule without a fold too, so there
        // any PROB column needs its lineage. Default inference keeps the
        // values of such facts, and analyses their lineage only to warn of
        // the ones that independence gets wrong.
        let default_inference = matches!(
            semiring_kind,
            uni_locy::SemiringKind::AddMultProb | uni_locy::SemiringKind::MaxMinProb
        );
        let probabilities = compiled.derives_probabilities();
        let reads_lineage =
            compiled.needs_provenance_tracker() || (!default_inference && probabilities);
        let warns_only =
            !reads_lineage && probabilities && semiring_kind == uni_locy::SemiringKind::AddMultProb;
        let records_annotations =
            compiled.reads_derivations() || (config.top_k_proofs > 0 && !warns_only);
        let mut needs_tracker = reads_lineage || warns_only;
        let mut logical = build_plan(needs_tracker)?;
        if needs_tracker
            && !records_annotations
            && default_inference
            && !compiled.assume_body_needs_provenance_tracker()
            && !uni_query::query::locy_planner::program_can_share_proofs(&logical)
        {
            needs_tracker = false;
            logical = build_plan(false)?;
        }
        let plan_time = plan_start.elapsed();

        // 2. Create executor + physical planner. The handle's statement
        // executor carries the writer, the WAL-replayed L0 of a read-only
        // open, the Xervo runtime, the registries and the custom functions;
        // built by hand it lacked the L0 manager, so Locy on a read-only
        // handle missed every WAL-only row Cypher saw.
        let executor_config = self.executor_config(config);
        let limits = LocyLimits::new(&executor_config, config);
        let df_executor = self.program_executor(executor_config, &env, &read_snapshot);

        let (session_ctx, planner, _prop_mgr) = df_executor
            .create_datafusion_planner(&self.db.properties, &config.params.clone().into())
            .await
            .map_err(|e| map_native_df_error(e, limits))?;

        // 3. Physical plan
        let exec_plan = planner
            .plan(&logical)
            .map_err(|e| map_native_df_error(e, limits))?;

        // 4. Create tracker for EXPLAIN commands or shared-proof detection
        let tracker: Option<Arc<uni_query::query::df_graph::ProvenanceStore>> =
            needs_tracker.then(|| {
                Arc::new(if records_annotations {
                    uni_query::query::df_graph::ProvenanceStore::new()
                } else {
                    uni_query::query::df_graph::ProvenanceStore::lineage_only()
                })
            });

        let (
            derived_store_slot,
            iteration_counts_slot,
            peak_memory_slot,
            warnings_slot,
            approximate_slot,
            command_results_slot,
            timeout_flag,
            incomplete_slot,
            profile_slot,
        ) = if let Some(program_exec) =
            exec_plan.downcast_ref::<uni_query::query::df_graph::LocyProgramExec>()
        {
            if let Some(ref t) = tracker {
                program_exec.set_derivation_tracker(Arc::clone(t));
            }
            if profile_capture.is_some() {
                program_exec.set_profile_enabled(true);
            }
            program_exec.set_allow_partial(config.allow_partial);
            (
                program_exec.derived_store_slot(),
                program_exec.iteration_counts_slot(),
                program_exec.peak_memory_slot(),
                program_exec.warnings_slot(),
                program_exec.approximate_slot(),
                program_exec.command_results_slot(),
                program_exec.timeout_flag(),
                program_exec.incomplete_slot(),
                Some(program_exec.profile_slot()),
            )
        } else {
            (
                Arc::new(std::sync::RwLock::new(None)),
                Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
                Arc::new(std::sync::RwLock::new(0usize)),
                Arc::new(std::sync::RwLock::new(Vec::new())),
                Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
                Arc::new(std::sync::RwLock::new(Vec::new())),
                Arc::new(std::sync::atomic::AtomicU8::new(0)),
                Arc::new(std::sync::RwLock::new(None)),
                None,
            )
        };

        // The base state the facts below are derived from, for incremental
        // ASSUME / ABDUCE (see `NativeExecutionAdapter::enable_top_level_baseline`).
        // Taken before the run, so a commit during it is detected afterwards.
        let base_before_run = base_fingerprint(self.db, &read_snapshot);

        // 5. Execute strata
        let _stats_batches = uni_query::Executor::collect_batches(&session_ctx, exec_plan)
            .await
            .map_err(|e| map_native_df_error(e, limits))?;

        // 5b. Hand the captured execution profile back to the profile() caller.
        if let (Some(capture), Some(slot)) = (profile_capture, profile_slot.as_ref())
            && let Ok(mut p) = slot.write()
            && let Some(prof) = p.take()
        {
            *capture.lock().unwrap_or_else(|e| e.into_inner()) = Some(prof);
        }

        // 5c. The program's budget covers what follows the run too: the
        // conversion and hydration of its facts and every command. Before,
        // only the operators and the checks between strata and iterations
        // consulted it, so a run that finished just inside its deadline went
        // on converting, hydrating and answering commands unbounded (a
        // 1200-item cross join: 2.6 s against a 614 ms timeout).
        let deadline = uni_common::deadline::deadline_after(start, limits.timeout);
        if let Some(mut detail) = incomplete_slot.read().ok().and_then(|g| g.clone())
            && !config.allow_partial
        {
            // The same error the end of this function would raise, without
            // first converting and hydrating facts nobody will see.
            name_program_rules(&mut detail, &generated_origins, &left_out);
            return Err(UniError::LocyIncomplete {
                detail: Box::new(detail),
            });
        }
        let mut commands_cut = false;
        if Instant::now() >= deadline
            && incomplete_slot.read().map(|g| g.is_none()).unwrap_or(false)
        {
            if !config.allow_partial {
                return Err(budget_spent(limits));
            }
            // The facts are complete; the commands are not run.
            if let Ok(mut slot) = incomplete_slot.write() {
                *slot = Some(commands_cut_short(&compiled, config, start, limits));
            }
            commands_cut = true;
        }

        // 6. Extract native DerivedStore
        let native_store = derived_store_slot
            .write()
            .unwrap()
            .take()
            .unwrap_or_default();

        // 7. Convert native DerivedStore → row-based RowStore for the commands
        //
        // A program that may not return partial facts stops converting and
        // hydrating them once its budget is spent, failing with the `Timeout`
        // it would raise afterwards anyway. Under `allow_partial` the facts
        // are returned complete (and hydrated), as documented.
        let strict_deadline = (!config.allow_partial).then_some(deadline);
        // Phase timings, for `profile()` only.
        let phase_log = profile_capture.map(|_| Arc::new(uni_query::LocyPhaseLog::default()));
        let commands_may_write = compiled.commands.iter().any(command_may_write);
        // The commands read rows of the rules they name, and only those are
        // converted and hydrated for them, when the rest would not be reused
        // as they are: the returned facts are built again after a write, and
        // are not built at all for a rule the caller left out.
        let read_rules = command_read_rules(&compiled)
            .filter(|_| commands_may_write || config.returned_rules != uni_locy::ReturnedRules::All)
            .map(Arc::new);
        let phase_started = Instant::now();
        let mut orch_store = native_store_to_row_store(
            &native_store,
            &compiled,
            strict_deadline,
            read_rules.as_deref(),
        )
        .map_err(|e| e.into_uni(limits))?;
        if let Some(log) = &phase_log {
            let facts = orch_store.values().map(|r| r.rows.len()).sum();
            log.record(
                "initial",
                "convert",
                orch_store.len(),
                facts,
                phase_started.elapsed(),
            );
        }

        // 7b. Enrich VID / EID integers → Node / Edge objects so commands can access
        //     node properties (d.name etc.) and IS-ref joins work correctly
        //     across FOLD-rule boundaries.
        {
            let phase_started = Instant::now();
            let orch_rows: HashMap<String, Vec<FactRow>> = orch_store
                .iter()
                .map(|(k, v)| (k.clone(), v.rows.clone()))
                .collect();
            let (hydrated_rules, hydrated_facts) = (
                orch_rows.len(),
                orch_rows.values().map(Vec::len).sum::<usize>(),
            );
            let (enriched_rows, hydration_warnings) = enrich_vids_with_nodes(
                &native_store,
                &compiled.rule_catalog,
                orch_rows,
                planner.graph_ctx(),
                planner.session_ctx(),
                strict_deadline,
            )
            .await
            .map_err(|DeadlinePassed| budget_spent(limits))?;
            if !hydration_warnings.is_empty()
                && let Ok(mut w) = warnings_slot.write()
            {
                w.extend(hydration_warnings);
            }
            for (name, rows) in enriched_rows {
                if let Some(rel) = orch_store.get_mut(&name) {
                    rel.rows = rows;
                }
            }
            if let Some(log) = &phase_log {
                log.record(
                    "initial",
                    "hydrate",
                    hydrated_rules,
                    hydrated_facts,
                    phase_started.elapsed(),
                );
            }
        }

        // Commands run in sequence: a command that writes (DERIVE, a Cypher
        // write) changes the state, and a later command that reads facts reads
        // them derived again in the new state — the strata the write can
        // affect, the rest reused (`locy_sequence`, shared with ASSUME bodies).
        // Each state's store is shared by reference, so a command that only
        // reads cannot change what a later one reads
        // (`locy_command_noninterference`).
        // ASSUME / ABDUCE may reuse these facts for the strata their mutations
        // cannot affect. Not when a provenance tracker ran: it can change PROB
        // values (shared-proof BDD) in ways a hypothetical re-evaluation,
        // which runs without one, does not reproduce. One that only warns
        // changes none.
        let hypothetical = compiled
            .commands
            .iter()
            .any(|c| matches!(c, CompiledCommand::Assume(_) | CompiledCommand::Abduce(_)));
        let changes_values = tracker.is_some() && !warns_only;
        let offer_baseline = !changes_values;
        let orch_store = Arc::new(orch_store);
        // The raw facts, kept only when something can reuse them: a later
        // state after a write, or a hypothetical command.
        let raw_facts = (commands_may_write || (hypothetical && offer_baseline))
            .then(|| Arc::new(native_store.clone()));

        // 8. Dispatch commands via native trait interfaces
        let native_ctx = NativeExecutionAdapter::new(
            self.db,
            &native_store,
            planner.graph_ctx().clone(),
            planner.session_ctx().clone(),
            config.params.clone().into(),
            self.tx_l0_override.clone(),
            read_snapshot.clone(),
            self.cancel.clone(),
        );
        // Propagate locy_l0 to the adapter for DERIVE/ASSUME/ABDUCE scoping.
        *native_ctx.locy_l0.lock().unwrap() = self.locy_l0.clone();
        *native_ctx.sequenced_tracker.lock().unwrap() = tracker.clone();
        // Every later evaluation of the program records provenance when its
        // own run did, and shares what remains of its budget. A hypothetical
        // state's warnings are not reported, so it needs no tracker for them.
        let mut native_ctx = native_ctx.with_budget(changes_values, start, limits.timeout);
        native_ctx.records_annotations = records_annotations;
        native_ctx.id_reservoir = self.id_reservoir.clone();
        native_ctx.max_memory = self.max_memory;
        native_ctx.read_rules = read_rules.clone();
        native_ctx.phase_log = phase_log.clone();
        let mut command_profiles: Vec<uni_query::LocyCommandProfile> = Vec::new();
        let mut top_level_baseline = false;
        if hypothetical
            && offer_baseline
            && let Some(raw) = &raw_facts
        {
            native_ctx.enable_top_level_baseline(
                base_before_run,
                Arc::clone(raw),
                Arc::clone(&orch_store),
            );
            top_level_baseline = true;
        }
        let mut sequence = CommandSequence::new(
            SequencePrograms {
                parent: &compiled,
                body: None,
            },
            SequenceScope::TopLevel,
            CommandFacts::top_level(raw_facts, orch_store, base_before_run.map(|b| b.token())),
            offer_baseline,
            top_level_baseline,
        );
        // A session program's writes are replayed later by `tx.apply`, where
        // a node created by an earlier command of the program gets a new id.
        // The first id such a node can have, to refuse a DERIVE that names one.
        let program_start_vid = match self.db.writer.as_ref() {
            Some(writer) if self.collect_derive && commands_may_write => {
                Some(writer.allocator.current_vid().await)
            }
            _ => None,
        };
        let mut locy_stats = LocyStats {
            total_iterations: iteration_counts_slot
                .read()
                .map(|c| c.values().sum::<usize>())
                .unwrap_or(0),
            peak_memory_bytes: peak_memory_slot.read().map(|v| *v).unwrap_or(0),
            ..LocyStats::default()
        };
        let approx_for_explain = approximate_slot
            .read()
            .map(|a| a.clone())
            .unwrap_or_default();
        // Collect inline results (QUERY, Cypher) already executed by run_program()
        let inline_map: HashMap<usize, CommandResult> =
            command_results_slot.write().unwrap().drain(..).collect();

        let mut command_results = Vec::new();
        let mut collected_derives: Vec<CollectedDeriveOutput> = Vec::new();
        let timed_out_early =
            commands_cut || timeout_flag.load(std::sync::atomic::Ordering::Relaxed) != 0;
        // Skip command dispatch when evaluation was cut short — the partial
        // derived store may be incomplete and QUERY would hit the expired
        // budget.
        if !timed_out_early {
            for (cmd_idx, cmd) in compiled.commands.iter().enumerate() {
                if let Some(result) = inline_map.get(&cmd_idx) {
                    // Already executed inline by run_program
                    command_results.push(result.clone());
                    continue;
                }
                // Each command runs only inside the program's budget.
                if Instant::now() >= deadline {
                    if !config.allow_partial {
                        return Err(budget_spent(limits));
                    }
                    merge_incomplete(
                        &mut native_ctx.rederivation_incomplete.lock().unwrap(),
                        commands_cut_short(&compiled, config, start, limits),
                    );
                    break;
                }
                let command_started = Instant::now();
                let stats_before = locy_stats.clone();
                let facts = if reads_facts(cmd) {
                    sequence
                        .facts(&native_ctx, config, &mut locy_stats)
                        .await
                        .map_err(|e| {
                            in_program_rules(
                                map_runtime_error(e, limits),
                                &generated_origins,
                                &left_out,
                            )
                        })?
                } else {
                    sequence.last_derived()
                };
                // A re-derivation cut short under `allow_partial` ends the
                // commands, as a cut-short run of the program does: the
                // facts are partial. The cut is reported in `incomplete`.
                if native_ctx.is_cut_short() {
                    break;
                }
                // The provenance and approximations of the state the command
                // reads: the program's own until the facts are derived again.
                let tracker = native_ctx.sequenced_tracker.lock().unwrap().clone();
                let approximate = native_ctx
                    .sequenced_approximate
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| approx_for_explain.clone());
                let outcome = match dispatch_native_command(
                    cmd,
                    &compiled,
                    &native_ctx,
                    config,
                    facts,
                    &mut locy_stats,
                    tracker,
                    &approximate,
                    self.collect_derive,
                    &mut collected_derives,
                    program_start_vid,
                )
                .await
                {
                    Ok(outcome) => outcome,
                    // The budget ran out inside the command (an in-memory
                    // QUERY checks it between rows, here or in an ASSUME
                    // body): under `allow_partial` a cut like any other, the
                    // command not answered.
                    Err(LocyError::Timeout { .. }) if config.allow_partial => {
                        merge_incomplete(
                            &mut native_ctx.rederivation_incomplete.lock().unwrap(),
                            commands_cut_short(&compiled, config, start, limits),
                        );
                        break;
                    }
                    Err(e) => {
                        return Err(in_program_rules(
                            map_runtime_error(e, limits),
                            &generated_origins,
                            &left_out,
                        ));
                    }
                };
                // A command whose own re-evaluations (ASSUME, ABDUCE) were
                // cut short answered from partial facts: not reported.
                if native_ctx.is_cut_short() {
                    break;
                }
                if phase_log.is_some() {
                    command_profiles.push(uni_query::LocyCommandProfile {
                        index: cmd_idx,
                        kind: command_kind(cmd).to_string(),
                        elapsed_ms: command_started.elapsed().as_secs_f64() * 1000.0,
                        facts_written: locy_stats.mutations_executed
                            - stats_before.mutations_executed,
                        strata_evaluated: locy_stats.sequenced_strata_evaluated
                            - stats_before.sequenced_strata_evaluated,
                        strata_reused: locy_stats.sequenced_strata_reused
                            - stats_before.sequenced_strata_reused,
                    });
                }
                command_results.push(outcome.result);
                if let Some(written) = outcome.written {
                    sequence.record_write(written);
                }
                // Test seam: time passing between a command's completion and
                // the check below (`sleep(ms)` makes the deadline pass there).
                fail::fail_point!("locy::after-command");
                // A command that finished past the deadline answered late:
                // the program overran its budget. Without `allow_partial`
                // that is the `Timeout` below; with it, the answer stands
                // (its work, a write included, is done) but the overrun is
                // reported and no later command runs. It used to go
                // unreported, a late result returned as on time.
                if config.allow_partial && Instant::now() > deadline {
                    merge_incomplete(
                        &mut native_ctx.rederivation_incomplete.lock().unwrap(),
                        commands_cut_short(&compiled, config, start, limits),
                    );
                    break;
                }
            }
        }
        let orch_store = sequence.finish(&native_ctx);
        let sequenced_warnings =
            std::mem::take(&mut *native_ctx.sequenced_warnings.lock().unwrap());
        if !sequenced_warnings.is_empty()
            && let Ok(mut w) = warnings_slot.write()
        {
            w.extend(sequenced_warnings);
        }

        // A command that ran past the deadline answered late: the program
        // overran its budget, which is reported, not returned as on time —
        // as the `Timeout` without `allow_partial`, in `incomplete` with it.
        // Judged at the instant `evaluation_time` ends, so a result reported
        // complete always took at most its budget.
        let finished = Instant::now();
        if finished > deadline {
            if !config.allow_partial {
                return Err(budget_spent(limits));
            }
            merge_incomplete(
                &mut native_ctx.rederivation_incomplete.lock().unwrap(),
                commands_cut_short(&compiled, config, start, limits),
            );
        }
        let evaluation_time = finished.duration_since(start);
        // ASSUME and ABDUCE plan strata again for each hypothetical state;
        // that planning ran inside `evaluation_time` and is planning too.
        let plan_time = plan_time + native_ctx.hypothetical_plan_time();

        // 9. Build the returned derived map, every rule hydrated.
        //
        // `LocyResult::derived` is public and holds every rule's facts, returned
        // by a command or not, so every rule is hydrated (the Python binding
        // converts the whole map too). It holds the facts the program derived
        // before its first command, the state its first command reads. Without
        // a write command, the command store is exactly these rows, already
        // hydrated, and is reused. A write command (DERIVE, a Cypher write)
        // changes the graph, and the entities the facts name are then read in
        // their state after the commands, so hydration runs again, as it
        // always did. (ASSUME and ABDUCE write only to a hypothetical overlay
        // that is discarded before this point.)
        //
        // `LocyConfig::returned_rules` narrows the map to the rules the
        // caller asked for; the rest are neither converted nor hydrated.
        let phase_started = Instant::now();
        let returned = &config.returned_rules;
        let convert = |name: &str| {
            native_store
                .get(name)
                .map(|batches| Ok((name.to_string(), record_batches_to_locy_rows(batches)?)))
        };
        let undecodable = |e: LocyError| RowsError::Decode(e).into_uni(limits);
        // Rules returned but not in the command store, which holds only what
        // the commands read: converted here, and hydrated below.
        let mut hydrate_result = commands_may_write;
        let mut base_derived: HashMap<String, Vec<FactRow>> = if commands_may_write {
            native_store
                .rule_names()
                .filter(|name| returned.includes(name))
                .filter_map(convert)
                .collect::<std::result::Result<_, LocyError>>()
                .map_err(undecodable)?
        } else {
            let mut rows: HashMap<String, Vec<FactRow>> = Arc::try_unwrap(orch_store.into_store())
                .unwrap_or_else(|shared| (*shared).clone())
                .into_iter()
                .filter(|(name, _)| returned.includes(name))
                .map(|(name, relation)| (name, relation.rows))
                .collect();
            let missing: Vec<(String, Vec<FactRow>)> = native_store
                .rule_names()
                .filter(|name| returned.includes(name) && !rows.contains_key(*name))
                .filter_map(convert)
                .collect::<std::result::Result<_, LocyError>>()
                .map_err(undecodable)?;
            if !missing.is_empty() {
                // Nothing wrote, so these are hydrated in the state the
                // command store's rows were. Hydrating the whole map again
                // would be correct too, and is what happens: it holds only
                // these rules unless a command read some of the returned
                // ones.
                let hydrated: HashMap<String, Vec<FactRow>> = std::mem::take(&mut rows);
                rows.extend(missing);
                let (enriched, hydration_warnings) = enrich_vids_with_nodes(
                    &native_store,
                    &compiled.rule_catalog,
                    rows,
                    planner.graph_ctx(),
                    planner.session_ctx(),
                    strict_deadline,
                )
                .await
                .map_err(|DeadlinePassed| budget_spent(limits))?;
                if !hydration_warnings.is_empty()
                    && let Ok(mut w) = warnings_slot.write()
                {
                    w.extend(hydration_warnings);
                }
                rows = enriched;
                rows.extend(hydrated);
                hydrate_result = false;
            }
            rows
        };
        // Every fact the program derived, returned or not.
        let derived_facts: usize = native_store
            .rule_names()
            .filter(|name| !uni_locy::magic::is_goal_directed_rule(name))
            .filter_map(|name| native_store.get(name))
            .flat_map(|batches| batches.iter())
            .map(|b| b.num_rows())
            .sum();

        let (result_rules, result_facts) = (
            base_derived.len(),
            base_derived.values().map(Vec::len).sum::<usize>(),
        );
        if let Some(log) = &phase_log
            && hydrate_result
        {
            log.record(
                "result",
                "convert",
                result_rules,
                result_facts,
                phase_started.elapsed(),
            );
        }

        // Stamp _approximate on facts in rules that had BDD fallback groups.
        let approximate_groups = approximate_slot
            .read()
            .map(|a| a.clone())
            .unwrap_or_default();
        for (rule_name, groups) in &approximate_groups {
            if !groups.is_empty()
                && let Some(rows) = base_derived.get_mut(rule_name)
            {
                for row in rows.iter_mut() {
                    row.insert("_approximate".to_string(), Value::Bool(true));
                }
            }
        }

        let enriched_derived = if hydrate_result {
            let phase_started = Instant::now();
            let (enriched, hydration_warnings) = enrich_vids_with_nodes(
                &native_store,
                &compiled.rule_catalog,
                base_derived,
                planner.graph_ctx(),
                planner.session_ctx(),
                strict_deadline,
            )
            .await
            .map_err(|DeadlinePassed| budget_spent(limits))?;
            if !hydration_warnings.is_empty()
                && let Ok(mut w) = warnings_slot.write()
            {
                w.extend(hydration_warnings);
            }
            if let Some(log) = &phase_log {
                log.record(
                    "result",
                    "hydrate",
                    result_rules,
                    result_facts,
                    phase_started.elapsed(),
                );
            }
            enriched
        } else {
            base_derived
        };

        // The profile handed back at 5b covers the strata; add what ran since.
        if let (Some(capture), Some(log)) = (profile_capture, &phase_log)
            && let Some(profile) = capture.lock().unwrap_or_else(|e| e.into_inner()).as_mut()
        {
            profile.phases = log.take();
            profile.commands = command_profiles;
        }

        // 10. Build DerivedFactSet from collected derives (session path only)
        let derived_fact_set = if !collected_derives.is_empty() {
            let mut all_vertices = HashMap::new();
            let mut all_edges = Vec::new();
            let mut all_queries = Vec::new();
            for output in collected_derives {
                for (label, verts) in output.vertices {
                    all_vertices
                        .entry(label)
                        .or_insert_with(Vec::new)
                        .extend(verts);
                }
                all_edges.extend(output.edges);
                all_queries.extend(output.queries);
            }
            Some(DerivedFactSet {
                vertices: all_vertices,
                edges: all_edges,
                stats: locy_stats.clone(),
                evaluated_at_version,
                mutation_queries: all_queries,
                // A Cypher write command's statement may read `$params`;
                // the replay runs it with the values it ran with here.
                mutation_params: config.params.clone(),
            })
        } else {
            None
        };

        // 11. Build final LocyResult
        let warnings = warnings_slot.read().map(|w| w.clone()).unwrap_or_default();
        // The program, the states it tried and its commands share one list.
        let notices = native_ctx
            .graph_ctx
            .take_warnings()
            .iter()
            .map(ToString::to_string)
            .collect();
        let mut incomplete = incomplete_slot.read().ok().and_then(|g| g.clone());
        // A re-derivation cut short under `allow_partial` (without it, it
        // already failed the program) is reported with the program's own.
        if let Some(cut) = native_ctx.rederivation_incomplete.lock().unwrap().take() {
            merge_incomplete(&mut incomplete, cut);
        }
        if let Some(detail) = incomplete.as_mut() {
            name_program_rules(detail, &generated_origins, &left_out);
        }
        // An over-budget evaluation is a hard error by default: partial,
        // possibly-unsound facts must not be returned silently. Callers that
        // want anytime / best-effort semantics opt in via `allow_partial`, which
        // returns the partial result with its `incomplete` diagnostics populated.
        if let Some(detail) = &incomplete
            && !config.allow_partial
        {
            return Err(UniError::LocyIncomplete {
                detail: Box::new(detail.clone()),
            });
        }
        let lazy = match (&original, &self.handle) {
            (Some(original), Some(handle))
                if lazy_capable && incomplete.is_none() && !promised.is_empty() =>
            {
                let materializer = SnapshotMaterializer {
                    db: handle.clone(),
                    program: DropOnStack::new(
                        uni_locy::magic::materialization_program(original, &promised),
                        deep_stack::needed(),
                    ),
                    stack: deep_stack::needed(),
                    config: LocyConfig {
                        goal_directed: uni_locy::GoalDirected::Off,
                        allow_partial: false,
                        // The materializer reads the rules it derives.
                        returned_rules: uni_locy::ReturnedRules::All,
                        ..config.clone()
                    },
                    read_snapshot: read_snapshot.clone(),
                    state_seen: self.state_seen(),
                    cancel: self.cancel.caller_only(),
                    max_memory: self.max_memory,
                    plugins: self.plugins.clone(),
                    notices: std::sync::Mutex::default(),
                };
                Some(uni_locy::LazyDerived::new(promised, Arc::new(materializer)))
            }
            _ => None,
        };
        Ok(build_locy_result(
            enriched_derived,
            command_results,
            &compiled,
            evaluation_time,
            plan_time,
            locy_stats,
            warnings,
            notices,
            approximate_groups,
            derived_fact_set,
            incomplete,
            self.counters.snapshot(),
            lazy,
            derived_facts,
        ))
    }

    /// Run only the fixpoint strata (no commands) via the native DataFusion path.
    ///
    /// Used by `re_evaluate_strata()` so that savepoint-scoped mutations from
    /// ASSUME/ABDUCE hypothetical states are visible — the `Executor` is configured
    /// with `self.db.writer`, which holds the active transaction handle.
    ///
    /// `reused` strata are copied from an earlier evaluation instead of
    /// derived (incremental ASSUME / ABDUCE).
    ///
    /// Returns the derived facts and the time spent building the logical
    /// plan, the same step the program's own `plan_time` measures.
    ///
    /// # Errors
    ///
    /// A planning or execution failure, and `UniError::LocyIncomplete` when
    /// the run stopped early (timeout, iteration limit) and
    /// `config.allow_partial` is unset: a hypothetical state's facts are then
    /// partial, and a command answering from them would answer short.
    async fn run_strata_native(
        &self,
        compiled: &CompiledProgram,
        config: &LocyConfig,
        reused: Option<uni_query::query::df_graph::ReusedStrata>,
        tracker: Option<Arc<ProvenanceStore>>,
    ) -> Result<StrataRun> {
        let plan_start = Instant::now();
        let env = Arc::new(
            self.db
                .planner_env(uni_query::ParamBinding::bound(config.params.clone()), false),
        );
        let query_planner = env.planner();
        // Reused strata are copied, not evaluated, so they are not planned.
        let plan_builder = uni_query::query::locy_planner::LocyPlanBuilder::new(&query_planner)
            .with_provenance(tracker.is_some())
            .with_reused_strata(
                reused
                    .as_ref()
                    .map(|r| r.positions.clone())
                    .unwrap_or_default(),
            );
        let semiring_kind = config
            .resolve()
            .map_err(|e| UniError::Query {
                message: format!("LocyConfigError: {e}"),
                query: None,
            })?
            .kind;
        // Planned as the program's own run is, model invocations included:
        // a rule calling a classifier derives the same facts here.
        let logical = plan_builder
            .build_program_plan_with_full_neural(
                compiled,
                config.max_iterations,
                config.effective_timeout(),
                config.max_derived_bytes,
                config.deterministic_best_by,
                config.strict_probability_domain,
                config.probability_epsilon,
                semiring_kind.is_exact(),
                config.max_bdd_variables,
                config.top_k_proofs,
                semiring_kind,
                std::sync::Arc::new(config.classifier_registry.clone()),
                config.classifier_cache.clone().or_else(|| {
                    Some(std::sync::Arc::new(uni_locy::ModelInvocationCache::new(
                        config.classifier_cache_max,
                    )))
                }),
                config
                    .classifier_provenance_store
                    .clone()
                    .or_else(|| Some(std::sync::Arc::new(uni_locy::NeuralProvenanceStore::new()))),
            )
            .map_err(plan_build_error)?;
        let plan_time = plan_start.elapsed();

        // The handle's statement executor, as the program's own run uses.
        let executor_config = self.executor_config(config);
        let limits = LocyLimits::new(&executor_config, config);
        // Over the buffer that holds the hypothetical state (or the session's
        // DERIVE output) and the snapshot the program's own run read: the
        // hypothetical state is that state plus the mutations, and the strata
        // it reuses were derived under it.
        let df_executor = self.program_executor(executor_config, &env, &self.read_snapshot);

        let (session_ctx, planner, _) = df_executor
            .create_datafusion_planner(&self.db.properties, &config.params.clone().into())
            .await
            .map_err(|e| map_native_df_error(e, limits))?;
        let exec_plan = planner
            .plan(&logical)
            .map_err(|e| map_native_df_error(e, limits))?;

        let (derived_store_slot, incomplete_slot, warnings_slot, approximate_slot) =
            if let Some(program_exec) =
                exec_plan.downcast_ref::<uni_query::query::df_graph::LocyProgramExec>()
            {
                if let Some(reused) = reused {
                    program_exec.set_reused_strata(reused);
                }
                if let Some(tracker) = tracker {
                    program_exec.set_derivation_tracker(tracker);
                }
                program_exec.set_allow_partial(config.allow_partial);
                (
                    program_exec.derived_store_slot(),
                    program_exec.incomplete_slot(),
                    program_exec.warnings_slot(),
                    program_exec.approximate_slot(),
                )
            } else {
                (
                    Arc::new(std::sync::RwLock::new(None)),
                    Arc::new(std::sync::RwLock::new(None)),
                    Arc::new(std::sync::RwLock::new(Vec::new())),
                    Arc::new(std::sync::RwLock::new(HashMap::new())),
                )
            };

        let _ = uni_query::Executor::collect_batches(&session_ctx, exec_plan)
            .await
            .map_err(|e| map_native_df_error(e, limits))?;
        let incomplete = incomplete_slot.read().ok().and_then(|g| g.clone());
        if let Some(detail) = &incomplete
            && !config.allow_partial
        {
            return Err(UniError::LocyIncomplete {
                detail: Box::new(detail.clone()),
            });
        }
        let store = derived_store_slot
            .write()
            .unwrap()
            .take()
            .unwrap_or_default();
        Ok(StrataRun {
            store,
            plan_time,
            warnings: warnings_slot.read().map(|w| w.clone()).unwrap_or_default(),
            query_warnings: planner.graph_ctx().take_warnings(),
            approximate: approximate_slot
                .read()
                .map(|a| a.clone())
                .unwrap_or_default(),
            incomplete,
        })
    }
}

/// What one run of a program's strata produced.
struct StrataRun {
    store: uni_query::query::df_graph::DerivedStore,
    /// Time spent building the logical plan.
    plan_time: Duration,
    warnings: Vec<RuntimeWarning>,
    /// The warnings a Cypher statement would give for the same reads.
    query_warnings: Vec<uni_query::QueryWarning>,
    /// Rules whose groups fell back to approximate probabilities.
    approximate: HashMap<String, Vec<String>>,
    /// How the run was cut short, when it was: only under `allow_partial`,
    /// since otherwise the cut is an error.
    incomplete: Option<uni_common::LocyIncomplete>,
}

/// The error for a program that spent its budget outside any operator: the
/// timeout an operator's deadline reports.
fn budget_spent(limits: LocyLimits) -> UniError {
    UniError::Timeout {
        timeout_ms: u64::try_from(limits.timeout.as_millis()).unwrap_or(u64::MAX),
    }
}

/// The `incomplete` record of a program whose facts are complete but whose
/// budget ran out before its commands did: a timeout with no rule
/// incomplete or skipped, every stratum evaluated.
fn commands_cut_short(
    compiled: &CompiledProgram,
    config: &LocyConfig,
    start: Instant,
    limits: LocyLimits,
) -> uni_common::LocyIncomplete {
    uni_common::LocyIncomplete {
        reason: uni_common::LocyIncompleteReason::Timeout,
        elapsed_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
        limit_ms: u64::try_from(limits.timeout.as_millis()).unwrap_or(u64::MAX),
        max_iterations: config.max_iterations,
        completed_strata: compiled.strata.len(),
        total_strata: compiled.strata.len(),
        incomplete_rules: Vec::new(),
        skipped_rules: Vec::new(),
        complement_rules_affected: Vec::new(),
    }
}

/// Folds `cut` into `into`: the first cut's reason, limits and strata
/// counts, every cut's incomplete, skipped and unsound rules, each once.
fn merge_incomplete(
    into: &mut Option<uni_common::LocyIncomplete>,
    cut: uni_common::LocyIncomplete,
) {
    let Some(existing) = into else {
        *into = Some(cut);
        return;
    };
    existing.elapsed_ms = existing.elapsed_ms.max(cut.elapsed_ms);
    for (all, more) in [
        (&mut existing.incomplete_rules, cut.incomplete_rules),
        (&mut existing.skipped_rules, cut.skipped_rules),
        (
            &mut existing.complement_rules_affected,
            cut.complement_rules_affected,
        ),
    ] {
        for rule in more {
            if !all.contains(&rule) {
                all.push(rule);
            }
        }
    }
}

/// [`LocyError::ModelCalibrationNotRegistered`] as its typed `UniError`.
fn calibration_contract_error(e: LocyError) -> UniError {
    match e {
        LocyError::ModelCalibrationNotRegistered {
            model,
            declared,
            registered,
        } => UniError::ModelCalibrationNotRegistered {
            model,
            declared,
            registered,
        },
        other => UniError::Query {
            message: format!("LocyRuntimeError: {other}"),
            query: None,
        },
    }
}

/// A failed re-evaluation as the error its command fails with, keeping the
/// typed cases typed: a cut-short run stays `LocyIncomplete` and a deadline
/// stays `Timeout`, as the program's own run reports them, instead of
/// becoming a message inside a generic runtime error.
fn uni_error_to_locy(e: UniError) -> LocyError {
    match e {
        UniError::LocyIncomplete { detail } => LocyError::Incomplete { detail },
        UniError::ModelCalibrationNotRegistered {
            model,
            declared,
            registered,
        } => LocyError::ModelCalibrationNotRegistered {
            model,
            declared,
            registered,
        },
        UniError::Timeout { timeout_ms } => {
            let limit = Duration::from_millis(timeout_ms);
            LocyError::Timeout {
                elapsed: limit,
                limit,
            }
        }
        // Kept typed (`LocyError::Engine`) so the caller gets the variant
        // back; a generic `Query` stays text.
        other => LocyError::executor(other.to_string(), other),
    }
}

// ── Hypothetical baselines (incremental ASSUME / ABDUCE, A4) ─────────────────

/// Identifies the shared base state a Locy evaluation reads under the session
/// path: the writer's current L0 buffer (which a flush replaces) and its write
/// counters (which a commit advances).
///
/// `None` when nothing needs checking: under a pinned read snapshot the base
/// state cannot move, and without a writer nothing can write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BaseFingerprint {
    l0: usize,
    version: u64,
    mutations: usize,
    pending_flush: usize,
}

impl BaseFingerprint {
    /// The fingerprint as one opaque value, for
    /// [`LocyExecutionContext::base_state_token`].
    fn token(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }
}

fn base_fingerprint(
    db: &crate::api::UniInner,
    read_snapshot: &Option<uni_store::runtime::SnapshotView>,
) -> Option<BaseFingerprint> {
    if read_snapshot.is_some() {
        return None;
    }
    let writer = db.writer.as_ref()?;
    let current = writer.l0_manager.get_current();
    let (version, mutations) = {
        let l0 = current.read();
        (l0.current_version, l0.mutation_count)
    };
    Some(BaseFingerprint {
        l0: Arc::as_ptr(&current) as usize,
        version,
        mutations,
        pending_flush: writer.l0_manager.get_pending_flush().len(),
    })
}

/// The facts of one earlier state and how to tell that it is still current.
struct HypotheticalBaseline {
    facts: Arc<uni_query::query::df_graph::DerivedStore>,
    /// The same facts hydrated in that state, when held.
    rows: Option<Arc<RowStore>>,
    /// The adapter's epoch when the facts were derived.
    epoch: u64,
    /// The base state when the facts were derived.
    base: Option<BaseFingerprint>,
}

// ── NativeExecutionAdapter — implements DerivedFactSource + LocyExecutionContext ─

struct NativeExecutionAdapter<'a> {
    db: &'a crate::api::UniInner,
    native_store: &'a uni_query::query::df_graph::DerivedStore,
    /// Execution contexts from the fixpoint planner for columnar query execution.
    graph_ctx: Arc<uni_query::query::df_graph::GraphExecutionContext>,
    session_ctx: Arc<parking_lot::RwLock<datafusion::prelude::SessionContext>>,
    /// Query parameters threaded from LocyConfig; passed to execute_subplan so
    /// that $param references in rule MATCH WHERE clauses are resolved.
    params: uni_common::Params,
    /// Private transaction L0 override for commit-time serialization.
    tx_l0_override: Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
    /// Pinned MVCC read snapshot (C1 frozen L0 generations + C2 version-pinned
    /// L1 storage), cloned from the `LocyEngine`. When present, command-dispatch
    /// pattern matching (`execute_pattern`) must read base facts from the frozen
    /// snapshot rather than live storage, so a Locy program's result does not
    /// depend on whether it runs via `session.locy()` (no snapshot) or
    /// `tx.locy()` (snapshot) — see REQ-1b. `None` for the session path.
    read_snapshot: Option<uni_store::runtime::SnapshotView>,
    /// The transaction's reserved ids, cloned from the `LocyEngine`.
    id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
    /// The program's own memory limit, cloned from the `LocyEngine`; it holds
    /// for each command.
    max_memory: Option<usize>,
    /// Locy-scoped L0 buffer. DERIVE mutations go here. ASSUME/ABDUCE fork from here.
    /// Protected by std::sync::Mutex for interior mutability (fork/restore swap the Arc).
    locy_l0: std::sync::Mutex<Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>>,
    /// Stack of saved L0 states for nested fork/restore (ASSUME inside ASSUME).
    l0_save_stack:
        std::sync::Mutex<Vec<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>>,
    /// Which mutation history the current state is: replaced by a fresh value
    /// on every write this adapter issues, restored by `restore_l0`. Two
    /// moments with equal epochs see the same Locy-issued writes, which is
    /// how a [`HypotheticalBaseline`] knows it still describes the state.
    epoch: std::sync::atomic::AtomicU64,
    /// Source of fresh epochs; never reused within the adapter.
    next_epoch: std::sync::atomic::AtomicU64,
    /// The epoch at each `fork_l0`, restored by the paired `restore_l0`.
    epoch_save_stack: std::sync::Mutex<Vec<u64>>,
    /// The names its writes were found free to use, across its statements.
    free_names: uni_common::core::name_claims::FreeNames,
    /// Facts of earlier states, innermost last: the program's own (when
    /// enabled), then one per enclosing ASSUME body.
    baselines: std::sync::Mutex<Vec<HypotheticalBaseline>>,
    /// Cancellation scope, cloned from the `LocyEngine`, for the Cypher
    /// statements command dispatch runs.
    cancel: crate::api::impl_query::CancelScope,
    /// Time spent planning the strata of hypothetical re-evaluations
    /// (`ASSUME` bodies, `ABDUCE` candidates) and of the re-derivations
    /// after a top-level write, in nanoseconds. Reported in the result's
    /// `plan_time` next to the program's own planning.
    hypothetical_plan_nanos: std::sync::atomic::AtomicU64,
    /// The provenance of the current top-level state, when the program
    /// records provenance (EXPLAIN, shared-proof detection): the program's
    /// own tracker, replaced by a fresh one each time the facts are derived
    /// again after a write.
    sequenced_tracker: std::sync::Mutex<Option<Arc<ProvenanceStore>>>,
    /// The approximate-probability groups of the current top-level state,
    /// once the facts were derived again after a write; `None` before.
    sequenced_approximate: std::sync::Mutex<Option<HashMap<String, Vec<String>>>>,
    /// Warnings raised while deriving the facts again after a write.
    sequenced_warnings: std::sync::Mutex<Vec<RuntimeWarning>>,
    /// Whether the program's own run recorded provenance that its values or
    /// its EXPLAIN depend on, not only its warnings (see
    /// [`CompiledProgram::needs_provenance_tracker`]): every re-evaluation
    /// then records it too, a hypothetical one included, since exact
    /// probabilities and EXPLAIN both depend on it, and reuses no stratum.
    records_provenance: bool,
    /// Whether a tracker of this program records derivations, or lineage
    /// alone (`ProvenanceStore::lineage_only`).
    records_annotations: bool,
    /// When the program's budget runs out: its start plus its timeout.
    /// Every re-evaluation runs with what remains, not a fresh timeout.
    deadline: Option<Instant>,
    /// The program's start and timeout, for the `Timeout` a check of
    /// `deadline` reports.
    budget: Option<(Instant, Duration)>,
    /// The re-evaluations cut short under `allow_partial`, merged; reported
    /// with the program's result.
    rederivation_incomplete: std::sync::Mutex<Option<uni_common::LocyIncomplete>>,
    /// Where conversion, hydration and re-evaluation times go when the
    /// program is profiled.
    phase_log: Option<Arc<uni_query::LocyPhaseLog>>,
    /// The rules whose rows the program's commands read, when only those are
    /// converted and hydrated (see `command_read_rules`); `None` for all.
    read_rules: Option<Arc<HashSet<String>>>,
}

impl<'a> NativeExecutionAdapter<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Threads the fixpoint planner's contexts, params, tx L0, and pinned read snapshot into the command-dispatch adapter; grouping into a struct would just move the argument list."
    )]
    fn new(
        db: &'a crate::api::UniInner,
        native_store: &'a uni_query::query::df_graph::DerivedStore,
        graph_ctx: Arc<uni_query::query::df_graph::GraphExecutionContext>,
        session_ctx: Arc<parking_lot::RwLock<datafusion::prelude::SessionContext>>,
        params: uni_common::Params,
        tx_l0_override: Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        cancel: crate::api::impl_query::CancelScope,
    ) -> Self {
        Self {
            db,
            native_store,
            graph_ctx,
            session_ctx,
            params,
            tx_l0_override,
            read_snapshot,
            id_reservoir: None,
            max_memory: None,
            locy_l0: std::sync::Mutex::new(None),
            l0_save_stack: std::sync::Mutex::new(Vec::new()),
            epoch: std::sync::atomic::AtomicU64::new(0),
            next_epoch: std::sync::atomic::AtomicU64::new(1),
            epoch_save_stack: std::sync::Mutex::new(Vec::new()),
            free_names: Default::default(),
            baselines: std::sync::Mutex::new(Vec::new()),
            cancel,
            hypothetical_plan_nanos: std::sync::atomic::AtomicU64::new(0),
            sequenced_tracker: std::sync::Mutex::new(None),
            sequenced_approximate: std::sync::Mutex::new(None),
            sequenced_warnings: std::sync::Mutex::new(Vec::new()),
            records_provenance: false,
            deadline: None,
            budget: None,
            rederivation_incomplete: std::sync::Mutex::new(None),
            phase_log: None,
            records_annotations: true,
            read_rules: None,
        }
    }

    /// The adapter for a program that records provenance when
    /// `records_provenance`, started at `start` with the budget `timeout`.
    fn with_budget(mut self, records_provenance: bool, start: Instant, timeout: Duration) -> Self {
        self.records_provenance = records_provenance;
        self.deadline = Some(uni_common::deadline::deadline_after(start, timeout));
        self.budget = Some((start, timeout));
        self
    }

    /// The `Timeout` of a program whose budget is spent, `None` while it
    /// is not (or without a budget).
    fn budget_spent(&self) -> Option<LocyError> {
        let (start, limit) = self.budget?;
        (start.elapsed() >= limit).then(|| self.timeout_error())
    }

    /// The `Timeout` the program's budget reports: its elapsed time and
    /// limit (zero without a budget, which has no deadline to pass).
    fn timeout_error(&self) -> LocyError {
        let (start, limit) = self.budget.unwrap_or((Instant::now(), Duration::ZERO));
        LocyError::Timeout {
            elapsed: start.elapsed(),
            limit,
        }
    }

    /// Runs a Cypher command of the program.
    ///
    /// Through the active buffer, so it sees what `DERIVE` and `ASSUME` wrote,
    /// over the snapshot the program reads; with the program's cancellation, what
    /// is left of its budget and its memory limit.
    async fn run_command(
        &self,
        ast: Query,
        params: uni_common::Params,
    ) -> std::result::Result<uni_query::QueryResult, LocyError> {
        self.run_command_typed(ast, params)
            .await
            .map_err(|e| self.command_error(e))
    }

    /// The error of a command as the program reports it.
    fn command_error(&self, error: UniError) -> LocyError {
        match error {
            // The budget is the program's, not the command's.
            UniError::Timeout { .. } if self.budget.is_some() => self.timeout_error(),
            e => LocyError::executor(e.to_string(), e),
        }
    }

    /// [`Self::run_command`] with the error as the statement raised it.
    async fn run_command_typed(
        &self,
        ast: Query,
        params: uni_common::Params,
    ) -> std::result::Result<uni_query::QueryResult, UniError> {
        let timeout = self
            .deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let run = StatementRun {
            overrides: QueryOverrides::new(timeout, self.max_memory),
            cancel: self.cancel.clone(),
            tx: self.active_l0().map(|l0| TxView {
                l0,
                id_reservoir: self.id_reservoir.clone(),
                snapshot: self.read_snapshot.clone(),
            }),
            free_names: self.free_names.clone(),
            ..StatementRun::new("<locy>", params)
        };
        let result = self.db.run_ast(ast, run).await?;
        for warning in result.warnings() {
            self.graph_ctx.push_warning(warning.clone());
        }
        Ok(result)
    }

    /// How many mutations the buffer the commands write to has taken.
    async fn mutation_count(&self) -> usize {
        if let Some(l0) = self.active_l0() {
            return l0.read().mutation_count;
        }
        self.db.get_mutation_count().await
    }

    /// The buffer the current state is in: the active Locy L0 (the
    /// hypothetical overlay inside `ASSUME` and `ABDUCE`), else the
    /// transaction's; `None` on a database without a writer.
    fn active_l0(&self) -> Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>> {
        let active = self.locy_l0.lock().unwrap().clone();
        active.or_else(|| self.tx_l0_override.clone())
    }

    /// Total planning time of the hypothetical re-evaluations run so far.
    fn hypothetical_plan_time(&self) -> Duration {
        Duration::from_nanos(
            self.hypothetical_plan_nanos
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// Offer the program's own facts to ASSUME / ABDUCE for reuse.
    ///
    /// `base` is the base state's fingerprint taken before the program ran.
    /// Valid until a Locy-issued write or a change of the base state.
    fn enable_top_level_baseline(
        &self,
        base: Option<BaseFingerprint>,
        facts: Arc<uni_query::query::df_graph::DerivedStore>,
        rows: Arc<RowStore>,
    ) {
        let baseline = HypotheticalBaseline {
            facts,
            rows: Some(rows),
            epoch: self.epoch.load(std::sync::atomic::Ordering::SeqCst),
            base,
        };
        self.baselines.lock().unwrap().insert(0, baseline);
    }

    /// Record that the state changed: a write is about to run.
    fn advance_epoch(&self) {
        let fresh = self
            .next_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.epoch.store(fresh, std::sync::atomic::Ordering::SeqCst);
    }

    /// Storage pinned to the transaction's snapshot version (C2) when a read
    /// snapshot is installed, else live storage. Mirrors
    /// `Executor::effective_storage` so command-dispatch reads honor the same L1
    /// version boundary the fixpoint planner used.
    fn effective_storage(&self) -> Arc<uni_store::storage::manager::StorageManager> {
        self.read_snapshot
            .as_ref()
            .and_then(|s| s.pinned_storage.clone())
            .unwrap_or_else(|| self.db.storage.clone())
    }

    /// The context an entity lookup scans through: the fixpoint's, on
    /// [`Self::effective_storage`] (pinned to the transaction's snapshot when
    /// one is installed), so a lookup and a Cypher read of the same entity see
    /// the same version.
    ///
    /// It reads the current state's L0 too ([`Self::state_ctx`]): inside an
    /// ASSUME body or an ABDUCE candidate that is the hypothetical overlay,
    /// so an entity the hypothetical mutation created resolves. Read through
    /// the program's own overlay instead, such an entity stayed a raw id, and
    /// a body EXPLAIN whose WHERE named it fell back to re-execution.
    fn lookup_ctx(&self) -> Arc<uni_query::query::df_graph::GraphExecutionContext> {
        self.state_ctx()
    }

    /// The context a read of the current state goes through: the active
    /// Locy L0 (the hypothetical overlay inside ASSUME / ABDUCE, else the
    /// program's own overlay or transaction L0) over the pinned snapshot's
    /// frozen generations and version-pinned storage when one is installed,
    /// else live L0 and storage; the fixpoint's context when none of these
    /// apply. It inherits the fixpoint context's budget and counters.
    ///
    /// REQ-1b: when a read snapshot is pinned (the `tx.locy()` path), base
    /// facts come from the frozen snapshot generations and the
    /// version-pinned storage, exactly as the fixpoint planner read them,
    /// not live state; otherwise a concurrent commit would leak into command
    /// dispatch. The active L0 stays live for read-your-writes, and the
    /// property manager stays on live storage, matching
    /// `Executor::create_datafusion_planner`.
    fn state_ctx(&self) -> Arc<uni_query::query::df_graph::GraphExecutionContext> {
        let active_l0 = self.active_l0();
        if (active_l0.is_some() || self.read_snapshot.is_some())
            && let Some(writer) = self.db.writer.as_ref()
        {
            let (current_l0, pending_flush_l0s) = match &self.read_snapshot {
                Some(snap) => (snap.main.clone(), snap.extra.clone()),
                None => (
                    writer.l0_manager.get_current(),
                    writer.l0_manager.get_pending_flush(),
                ),
            };
            let l0_ctx = uni_query::query::df_graph::L0Context {
                current_l0: Some(current_l0),
                transaction_l0: active_l0,
                pending_flush_l0s,
            };
            // The program's state over another L0 view (#207).
            return Arc::new(self.graph_ctx.nested(
                self.effective_storage(),
                l0_ctx,
                Arc::clone(self.graph_ctx.planner_env()),
            ));
        }
        self.graph_ctx.clone()
    }
}

#[async_trait]
impl DerivedFactSource for NativeExecutionAdapter<'_> {
    fn params(&self) -> &uni_common::Params {
        &self.params
    }

    fn lookup_derived(&self, rule_name: &str) -> std::result::Result<Vec<FactRow>, LocyError> {
        let batches = self
            .native_store
            .get(rule_name)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        record_batches_to_locy_rows(batches)
    }

    fn lookup_derived_batches(
        &self,
        rule_name: &str,
    ) -> std::result::Result<Vec<RecordBatch>, LocyError> {
        Ok(self
            .native_store
            .get(rule_name)
            .map(|v| v.to_vec())
            .unwrap_or_default())
    }

    async fn execute_pattern(
        &self,
        pattern: &Pattern,
        where_conditions: &[Expr],
    ) -> std::result::Result<Vec<RecordBatch>, LocyError> {
        self.execute_read(
            build_match_return_query(pattern, where_conditions),
            &self.params,
        )
        .await
    }

    async fn execute_read(
        &self,
        query: Query,
        params: &uni_common::Params,
    ) -> std::result::Result<Vec<RecordBatch>, LocyError> {
        // The program's environment (its catalog providers and parameters),
        // over the current schema.
        let logical_plan = self
            .graph_ctx
            .planner_env()
            .with_schema(self.db.schema.schema().clone())
            .planner()
            .plan(query)
            .map_err(|e| LocyError::executor(e.to_string(), e))?;

        // Storage pinned to the transaction's snapshot version (C2) when a read
        // snapshot is installed, else live storage.
        let effective_storage = self.effective_storage();
        // The current state: the active Locy L0 (the hypothetical overlay
        // inside ASSUME / ABDUCE) over the pinned snapshot (REQ-1b).
        let state_ctx = self.state_ctx();
        let effective_ctx = &state_ctx;

        // Use the fixpoint planner's execution contexts directly via execute_subplan.
        uni_query::query::df_graph::common::execute_subplan(
            &logical_plan,
            params,
            &HashMap::new(),
            effective_ctx,
            &self.session_ctx,
            &effective_storage,
            &self.db.schema.schema(),
            None, // Locy fixpoint path is read-only
        )
        .await
        .map_err(|e| LocyError::executor(e.to_string(), e))
    }

    async fn lookup_nodes_by_vids(
        &self,
        vids: &[u64],
    ) -> std::result::Result<HashMap<u64, Value>, LocyError> {
        self.lookup_entities_by_id(vids, EntityKind::Node).await
    }

    async fn lookup_edges_by_eids(
        &self,
        eids: &[u64],
    ) -> std::result::Result<HashMap<u64, Value>, LocyError> {
        self.lookup_entities_by_id(eids, EntityKind::Edge).await
    }
}

#[async_trait]
impl LocyExecutionContext for NativeExecutionAdapter<'_> {
    async fn execute_cypher_read(
        &self,
        ast: Query,
    ) -> std::result::Result<Vec<FactRow>, LocyError> {
        // A Cypher command that writes changes the state a hypothetical
        // baseline describes.
        if uni_locy::incremental::query_may_write(&ast) {
            self.advance_epoch();
        }
        let result = self.run_command(ast, self.params.clone()).await?;
        Ok(result
            .into_rows()
            .into_iter()
            .map(|row| {
                let cols: Vec<String> = row.columns().to_vec();
                cols.into_iter().zip(row.into_values()).collect()
            })
            .collect())
    }

    async fn execute_mutation(
        &self,
        ast: Query,
        params: uni_common::Params,
    ) -> std::result::Result<usize, LocyError> {
        // Advanced before running: a mutation that fails part way may still
        // have written.
        self.advance_epoch();
        let before = self.mutation_count().await;
        self.run_command(ast, params).await?;
        Ok(self.mutation_count().await.saturating_sub(before))
    }

    async fn apply_proposal(&self, ast: Query) -> std::result::Result<bool, LocyError> {
        // Marking the buffer is safe only on a copy: rows it lets in must not
        // reach a transaction.
        if self.l0_save_stack.lock().unwrap().is_empty() {
            return Err(LocyError::SavepointFailed {
                message: "a proposal needs a forked state".into(),
            });
        }
        self.advance_epoch();
        let state = self.active_l0();
        let mark = |on: bool| {
            if let Some(l0) = &state {
                l0.write().proposals = on;
            }
        };
        mark(true);
        let applied = self.run_command_typed(ast, uni_common::Params::new()).await;
        mark(false);
        match applied {
            Ok(_) => Ok(true),
            Err(UniError::Constraint { .. }) => Ok(false),
            Err(e) => Err(self.command_error(e)),
        }
    }

    fn properties_to_supply(&self, edge_type: &str) -> Vec<String> {
        self.db.schema.schema().properties_to_supply(edge_type)
    }

    async fn fork_l0(&self) -> std::result::Result<(), LocyError> {
        let mut guard = self.locy_l0.lock().unwrap();
        let current = guard.as_ref().ok_or_else(|| LocyError::SavepointFailed {
            message: "no active Locy L0 to fork".into(),
        })?;
        // Clone the current L0 buffer (deep copy — forked WAL is None)
        let cloned = Arc::new(parking_lot::RwLock::new(current.read().clone()));
        // Save the original, replace with the clone for hypothetical mutations
        let previous = guard.replace(cloned).unwrap();
        self.l0_save_stack.lock().unwrap().push(previous);
        self.epoch_save_stack
            .lock()
            .unwrap()
            .push(self.epoch.load(std::sync::atomic::Ordering::SeqCst));
        Ok(())
    }

    async fn restore_l0(&self) -> std::result::Result<(), LocyError> {
        let saved =
            self.l0_save_stack
                .lock()
                .unwrap()
                .pop()
                .ok_or_else(|| LocyError::SavepointFailed {
                    message: "no saved L0 to restore".into(),
                })?;
        let mut guard = self.locy_l0.lock().unwrap();
        *guard = Some(saved);
        // The restored buffer is the state at the fork, so is its epoch.
        if let Some(epoch) = self.epoch_save_stack.lock().unwrap().pop() {
            self.epoch.store(epoch, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    }

    async fn re_evaluate_strata(
        &self,
        program: &CompiledProgram,
        config: &LocyConfig,
    ) -> std::result::Result<RowStore, LocyError> {
        Ok(self
            .re_evaluate_strata_reusing(program, config, None)
            .await?
            .rows)
    }

    fn reuse_baseline(&self) -> Option<uni_query::query::df_graph::StrataBaseline> {
        let baselines = self.baselines.lock().unwrap();
        let top = baselines.last()?;
        let current = self.epoch.load(std::sync::atomic::Ordering::SeqCst);
        // The innermost baseline is the newest; if it is stale, so is every
        // older one (a Locy write since, or the base state moved).
        (top.epoch == current && top.base == base_fingerprint(self.db, &self.read_snapshot)).then(
            || uni_query::query::df_graph::StrataBaseline {
                facts: top.facts.clone(),
                rows: top.rows.clone(),
            },
        )
    }

    fn push_reuse_baseline(&self, baseline: uni_query::query::df_graph::StrataBaseline) {
        let entry = HypotheticalBaseline {
            facts: baseline.facts,
            rows: baseline.rows,
            epoch: self.epoch.load(std::sync::atomic::Ordering::SeqCst),
            base: base_fingerprint(self.db, &self.read_snapshot),
        };
        self.baselines.lock().unwrap().push(entry);
    }

    fn pop_reuse_baseline(&self) {
        self.baselines.lock().unwrap().pop();
    }

    async fn re_evaluate_strata_reusing(
        &self,
        program: &CompiledProgram,
        config: &LocyConfig,
        reused: Option<uni_query::query::df_graph::ReusedStrata>,
    ) -> std::result::Result<uni_query::query::df_graph::ReEvaluation, LocyError> {
        // A hypothetical state records provenance when the program does:
        // exact probabilities are corrected only with a tracker, so without
        // one an ASSUME body read the independence approximation of a value
        // the same QUERY at the top level read exactly, and a body EXPLAIN
        // had no derivations to show. A reused stratum carries no
        // provenance, so nothing is reused then.
        let tracker = self.records_provenance.then(|| {
            Arc::new(if self.records_annotations {
                ProvenanceStore::new()
            } else {
                ProvenanceStore::lineage_only()
            })
        });
        let reused = if tracker.is_some() { None } else { reused };
        let (evaluation, run_warnings) = self
            .re_evaluate_with(program, config, reused, tracker)
            .await?;
        for w in &run_warnings {
            tracing::warn!(rule = %w.rule_name, "{}", w.message);
        }
        Ok(evaluation)
    }

    async fn re_evaluate_sequenced(
        &self,
        program: &CompiledProgram,
        config: &LocyConfig,
        reused: Option<uni_query::query::df_graph::ReusedStrata>,
    ) -> std::result::Result<uni_query::query::df_graph::ReEvaluation, LocyError> {
        // A program that records provenance records it for the new state
        // too, so EXPLAIN after a write reads the derivations of the facts it
        // explains. A reused stratum would carry no provenance, so nothing is
        // reused then.
        let tracker = self
            .sequenced_tracker
            .lock()
            .unwrap()
            .as_ref()
            .map(|t| Arc::new(t.fresh_like()));
        let had_tracker = tracker.is_some();
        let reused = if had_tracker { None } else { reused };
        let (evaluation, run_warnings) = self
            .re_evaluate_with(program, config, reused, tracker.clone())
            .await?;
        if had_tracker {
            *self.sequenced_tracker.lock().unwrap() = tracker;
        }
        *self.sequenced_approximate.lock().unwrap() = Some(evaluation.approximate.clone());
        self.sequenced_warnings.lock().unwrap().extend(run_warnings);
        Ok(evaluation)
    }

    fn base_state_token(&self) -> Option<u64> {
        base_fingerprint(self.db, &self.read_snapshot).map(|b| b.token())
    }

    fn notice(&self, text: String) {
        self.graph_ctx
            .push_warning(uni_query::QueryWarning::Other(text));
    }

    fn is_cut_short(&self) -> bool {
        self.rederivation_incomplete.lock().unwrap().is_some()
    }

    fn check_interrupt(&self) -> std::result::Result<(), LocyError> {
        if self.cancel.is_cancelled() {
            // The message `map_runtime_error` maps to `UniError::Cancelled`,
            // as an operator's cancellation reads.
            return Err(LocyError::ExecutorError {
                message: "Query cancelled".to_string(),
            });
        }
        match self.budget_spent() {
            Some(spent) => Err(spent),
            None => Ok(()),
        }
    }
}

impl NativeExecutionAdapter<'_> {
    /// Re-evaluates `program`'s strata in the current state, copying the
    /// `reused` strata, recording provenance into `tracker` when given.
    ///
    /// The run gets what remains of the program's budget, not a fresh
    /// timeout. When it is cut short (budget, `max_iterations`), it fails
    /// with [`LocyError::Incomplete`] unless `config.allow_partial`, in
    /// which case its partial facts are returned and the cut is recorded
    /// for the program's result.
    ///
    /// Returns the facts, with their provenance and approximate-probability
    /// groups, and the warnings the run and the hydration raised.
    async fn re_evaluate_with(
        &self,
        program: &CompiledProgram,
        config: &LocyConfig,
        reused: Option<uni_query::query::df_graph::ReusedStrata>,
        tracker: Option<Arc<ProvenanceStore>>,
    ) -> std::result::Result<
        (
            uni_query::query::df_graph::ReEvaluation,
            Vec<RuntimeWarning>,
        ),
        LocyError,
    > {
        let reused_positions = reused
            .as_ref()
            .map(|r| r.positions.clone())
            .unwrap_or_default();
        // Rows already hydrated in this state, for rules only reused strata
        // derive (a name an evaluated stratum also derives — a body rule
        // shadowing a parent rule — takes the evaluated facts, as the run's
        // store does).
        let rehydrate_free: HashMap<String, RowRelation> =
            match reused.as_ref().and_then(|r| r.hydrated.clone()) {
                Some(hydrated) => {
                    let evaluated: HashSet<&str> = program
                        .strata
                        .iter()
                        .enumerate()
                        .filter(|(pos, _)| !reused_positions.contains(pos))
                        .flat_map(|(_, s)| s.rules.iter().map(|r| r.name.as_str()))
                        .collect();
                    program
                        .strata
                        .iter()
                        .enumerate()
                        .filter(|(pos, _)| reused_positions.contains(pos))
                        .flat_map(|(_, s)| &s.rules)
                        .filter(|r| !evaluated.contains(r.name.as_str()))
                        .filter_map(|r| {
                            hydrated
                                .get(&r.name)
                                .map(|rel| (r.name.clone(), rel.clone()))
                        })
                        .collect()
                }
                None => HashMap::new(),
            };
        let strata_only = CompiledProgram {
            strata: program.strata.clone(),
            rule_catalog: program.rule_catalog.clone(),
            model_catalog: program.model_catalog.clone(),
            warnings: vec![],
            commands: vec![],
        };
        // Pass the current locy_l0 so re-evaluation sees hypothetical state.
        let locy_l0 = self.locy_l0.lock().unwrap().clone();
        let engine = LocyEngine {
            // Shared, not fresh: this re-entry's scans belong to the same
            // evaluation, and a second set would be harvested by nobody. The
            // adapter's graph context is where the evaluation's counters
            // already live, so they are taken from there rather than duplicated
            // onto the adapter.
            counters: self
                .graph_ctx
                .counters()
                .cloned()
                .unwrap_or_else(|| std::sync::Arc::new(uni_store::QueryCounters::new())),
            // The evaluation's pool, from the same place and for the same
            // reason as its counters.
            statement_memory: self
                .graph_ctx
                .memory_pool()
                .cloned()
                .map(uni_query::query::executor::core::StatementMemory::with_pool)
                .unwrap_or_default(),
            tx_l0_override: locy_l0.clone(),
            locy_l0,
            id_reservoir: self.id_reservoir.clone(),
            collect_derive: false,
            // The program's own pinned snapshot: the hypothetical state is
            // that state plus the fork's mutations, and reused strata were
            // derived from it.
            read_snapshot: self.read_snapshot.clone(),
            max_memory: self.max_memory,
            ..LocyEngine::new(
                self.db,
                // Already merged into the program.
                &self.db.locy_rule_registry,
                self.cancel.clone(),
                // Runs strata of a program already authorized as a whole; it
                // is not an entry point and does not reach the authorization.
                // Its statements resolve plugins in the registries in scope.
                uni_query::PluginContext::current().without_principal(),
            )
        };
        // What remains of the program's budget; an exhausted one stops the
        // run before its first stratum, as an interruption.
        let remaining_config;
        let config = match self.deadline {
            Some(deadline) => {
                remaining_config = LocyConfig {
                    timeout: Some(deadline.saturating_duration_since(Instant::now())),
                    ..config.clone()
                };
                &remaining_config
            }
            None => config,
        };
        let phase_started = Instant::now();
        let StrataRun {
            store: native_store,
            plan_time,
            warnings: mut run_warnings,
            query_warnings,
            approximate,
            incomplete,
        } = engine
            .run_strata_native(&strata_only, config, reused, tracker.clone())
            .await
            .map_err(uni_error_to_locy)?;
        for warning in query_warnings {
            self.graph_ctx.push_warning(warning);
        }
        if let Some(log) = &self.phase_log {
            let rules = native_store.rule_names().count();
            let facts = native_store
                .rule_names()
                .filter_map(|n| native_store.get(n))
                .flat_map(|b| b.iter())
                .map(|b| b.num_rows())
                .sum();
            log.record(
                "re_evaluation",
                "strata",
                rules,
                facts,
                phase_started.elapsed(),
            );
        }
        if let Some(cut) = incomplete {
            // `run_strata_native` returns a cut-short run only under
            // `allow_partial`.
            merge_incomplete(&mut self.rederivation_incomplete.lock().unwrap(), cut);
        }
        self.hypothetical_plan_nanos.fetch_add(
            u64::try_from(plan_time.as_nanos()).unwrap_or(u64::MAX),
            std::sync::atomic::Ordering::Relaxed,
        );
        // Bounded as the program's own conversion and hydration are: only
        // when partial facts may not be returned.
        let strict_deadline = self.deadline.filter(|_| !config.allow_partial);
        let spent = |DeadlinePassed| self.timeout_error();
        let phase_started = Instant::now();
        let mut store = native_store_to_row_store(
            &native_store,
            program,
            strict_deadline,
            self.read_rules.as_deref(),
        )
        .map_err(|e| match e {
            RowsError::DeadlinePassed => self.timeout_error(),
            RowsError::Decode(e) => e,
        })?;
        if let Some(log) = &self.phase_log {
            let facts = store.values().map(|r| r.rows.len()).sum();
            log.record(
                "re_evaluation",
                "convert",
                store.len(),
                facts,
                phase_started.elapsed(),
            );
        }

        // Enrich VID / EID integers → Node / Edge objects so QUERY inside
        // ASSUME/ABDUCE can access node properties and IS-ref joins work.
        // Rows reused already hydrated are not looked up again.
        let store_rows: HashMap<String, Vec<FactRow>> = store
            .iter()
            .filter(|(k, _)| !rehydrate_free.contains_key(*k))
            .map(|(k, v)| (k.clone(), v.rows.clone()))
            .collect();

        // Enrichment resolves each vid by scanning exactly those vertices (`lookup_vertices`).
        // It MUST read through the same hypothetical `locy_l0` overlay the fixpoint
        // just used — otherwise a node created only inside this ASSUME/ABDUCE block
        // (which lives in the forked overlay, not base storage) is not found, the
        // vid stays a bare `Value::Int`, and any predicate reading its properties
        // (e.g. `QUERY ... WHERE b.name = 'B'`) evaluates `Int.name` → NULL and
        // silently drops the row. Rebuild an overlay-aware context mirroring the
        // command-dispatch path (`dispatch`/`execute_pattern`).
        let enrich_ctx = self.state_ctx();
        let phase_started = Instant::now();
        let (hydrated_rules, hydrated_facts) = (
            store_rows.len(),
            store_rows.values().map(Vec::len).sum::<usize>(),
        );
        let (enriched, hydration_warnings) = enrich_vids_with_nodes(
            &native_store,
            &program.rule_catalog,
            store_rows,
            &enrich_ctx,
            &self.session_ctx,
            strict_deadline,
        )
        .await
        .map_err(spent)?;
        run_warnings.extend(hydration_warnings);
        for (name, rows) in enriched {
            if let Some(rel) = store.get_mut(&name) {
                rel.rows = rows;
            }
        }
        store.extend(rehydrate_free);
        if let Some(log) = &self.phase_log {
            log.record(
                "re_evaluation",
                "hydrate",
                hydrated_rules,
                hydrated_facts,
                phase_started.elapsed(),
            );
        }

        Ok((
            uni_query::query::df_graph::ReEvaluation {
                rows: store,
                facts: Some(Arc::new(native_store)),
                reused: reused_positions,
                tracker,
                approximate,
            },
            run_warnings,
        ))
    }
}

/// Refuses a schema or administrative command (`CREATE LABEL`, `VACUUM`,
/// `COPY`) and a Cypher command calling a `Schema`- or `Dbms`-mode procedure
/// (`uni.schema.createLabel`, `uni.admin.snapshot.restore`, …) where its
/// effect could not be contained: anywhere in a session-level program, whose
/// writes are only collected for `tx.apply` and whose overlay is discarded,
/// and anywhere in an `ASSUME` body, which is hypothetical. These procedures
/// act on the catalog or the storage directly, not on the overlay, so they
/// would take effect at once — a session program ran
/// `uni.admin.snapshot.create()` and `uni.schema.dropLabel()` for real.
///
/// A procedure declaring `SideEffects::ExternalIo` is refused in the same
/// places for the same reason: what it does outside the database happens at
/// once, and neither the discarded overlay nor the hypothetical state reaches
/// it.
fn refuse_undeferrable_procedures(
    commands: &[CompiledCommand],
    session_level: bool,
    in_assume: bool,
    registered_mode: impl Fn(&str) -> Option<uni_plugin::traits::procedure::ProcedureMode> + Copy,
    registered_effects: impl Fn(&str) -> Option<uni_plugin::SideEffects> + Copy,
) -> Result<()> {
    use uni_plugin::traits::procedure::ProcedureMode;
    for command in commands {
        match command {
            CompiledCommand::Cypher(q) if session_level || in_assume => {
                let place = if in_assume {
                    "an ASSUME body"
                } else {
                    "a session-level Locy program"
                };
                if let Some(name) = uni_query::called_procedures(q).into_iter().find(|name| {
                    registered_effects(name) == Some(uni_plugin::SideEffects::ExternalIo)
                }) {
                    return Err(UniError::Query {
                        message: format!(
                            "procedure '{name}' declares external side effects \
                             (SideEffects::ExternalIo) and cannot run in {place}: what it does \
                             outside the database is immediate and cannot be deferred or \
                             discarded. Call it in a transaction (tx.locy / tx.execute) or a \
                             plain query instead."
                        ),
                        query: None,
                    });
                }
                if let Query::Schema(schema_command) = q
                    && !schema_command.is_read_only()
                {
                    return Err(UniError::Query {
                        message: format!(
                            "a schema or administrative statement cannot run in {place}: its \
                             effect is immediate and cannot be deferred or discarded. Run it \
                             with session.run() or in a transaction (tx.locy / tx.execute)."
                        ),
                        query: None,
                    });
                }
                let mode = uni_query::strongest_procedure_mode(q, &registered_mode);
                if matches!(mode, Some(m) if !matches!(m, ProcedureMode::Read | ProcedureMode::Write))
                {
                    return Err(UniError::Query {
                        message: format!(
                            "a schema or administrative procedure cannot run in {place}: its \
                             effect is immediate and cannot be deferred or discarded. Run it \
                             with session.run() (administrative) or in a transaction (schema)."
                        ),
                        query: None,
                    });
                }
            }
            CompiledCommand::Assume(a) => {
                refuse_undeferrable_procedures(
                    &a.body_commands,
                    session_level,
                    true,
                    registered_mode,
                    registered_effects,
                )?;
            }
            _ => {}
        }
    }
    Ok(())
}

// ── Native command dispatch ───────────────────────────────────────────────────

/// Whether `cmd` can write to the graph its program runs against: a DERIVE,
/// or a Cypher command that is not read-only. ASSUME and ABDUCE write only
/// to a hypothetical state they discard.
fn command_may_write(cmd: &CompiledCommand) -> bool {
    match cmd {
        CompiledCommand::DeriveCommand(_) => true,
        CompiledCommand::Cypher(q) => uni_locy::incremental::query_may_write(q),
        _ => false,
    }
}

/// The catalog keys of the rules whose rows `program`'s commands read, or
/// `None` when that is every rule.
///
/// A `QUERY` reads the rule it names. A `DERIVE` re-runs its rule's body
/// against the rows of the rules that body references directly, negated
/// references included (`resolve_clause_with_is_refs`), and reads its own
/// rule's rows when that rule is not a `DERIVE` rule. `VALIDATE` reads the
/// fact batches, not rows; a Cypher command and `CALIBRATE` read no facts.
///
/// `ASSUME`, `ABDUCE` and `EXPLAIN RULE` read more than they name: an
/// explanation follows references transitively, a hypothetical state reuses
/// and returns every rule. A program holding one reads everything, as does
/// one naming a rule the catalog does not resolve.
fn command_read_rules(program: &CompiledProgram) -> Option<HashSet<String>> {
    let resolve = |reference: &str| {
        uni_locy::names::resolve_unique(program.rule_catalog.keys().map(String::as_str), reference)
            .map(str::to_string)
    };
    let mut rules = HashSet::new();
    for command in &program.commands {
        match command {
            CompiledCommand::GoalQuery(q) => {
                rules.insert(resolve(&q.rule_name.to_string())?);
            }
            CompiledCommand::DeriveCommand(dc) => {
                let key = resolve(&dc.rule_name.to_string())?;
                for clause in &program.rule_catalog.get(&key)?.clauses {
                    for reference in &clause.binding.plan()?.refs {
                        rules.insert(resolve(&reference.rule)?);
                    }
                }
                rules.insert(key);
            }
            CompiledCommand::Validate(_)
            | CompiledCommand::Cypher(_)
            | CompiledCommand::Calibrate(_) => {}
            CompiledCommand::Assume(_)
            | CompiledCommand::Abduce(_)
            | CompiledCommand::ExplainRule(_) => return None,
        }
    }
    Some(rules)
}

/// A command's kind, as the profile names it.
fn command_kind(cmd: &CompiledCommand) -> &'static str {
    match cmd {
        CompiledCommand::GoalQuery(_) => "QUERY",
        CompiledCommand::Assume(_) => "ASSUME",
        CompiledCommand::Abduce(_) => "ABDUCE",
        CompiledCommand::ExplainRule(_) => "EXPLAIN RULE",
        CompiledCommand::DeriveCommand(_) => "DERIVE",
        CompiledCommand::Cypher(_) => "CYPHER",
        CompiledCommand::Calibrate(_) => "CALIBRATE",
        CompiledCommand::Validate(_) => "VALIDATE",
    }
}

/// What a top-level command produced.
struct DispatchOutcome {
    result: CommandResult,
    /// The footprint of what it wrote, when it wrote: the facts later
    /// commands read must be derived again.
    written: Option<uni_locy::incremental::MutationFootprint>,
}

impl DispatchOutcome {
    fn read(result: CommandResult) -> Self {
        Self {
            result,
            written: None,
        }
    }
}

/// Refuses a session-level DERIVE that names a node an earlier command of
/// the same program created.
///
/// A session program's writes come back as a `DerivedFactSet` that
/// `tx.apply` replays, and a DERIVE's statements find the nodes they connect
/// by id. A node an earlier command created exists only in the program's
/// ephemeral overlay; the replay creates it again under a new id, so the
/// DERIVE's statement would match nothing and its edge would be silently
/// lost. Nodes allocated before the program started, or not in the overlay,
/// exist outside it.
fn refuse_program_created_endpoints(
    ctx: &NativeExecutionAdapter<'_>,
    rule: &str,
    bound_vids: &std::collections::BTreeSet<u64>,
    program_start_vid: Option<u64>,
) -> std::result::Result<(), LocyError> {
    let Some(start) = program_start_vid else {
        return Ok(());
    };
    let Some(overlay) = ctx.locy_l0.lock().unwrap().clone() else {
        return Ok(());
    };
    let overlay = overlay.read();
    let created = bound_vids.iter().find(|vid| {
        **vid >= start
            && overlay
                .vertex_labels
                .contains_key(&uni_common::core::id::Vid::new(**vid))
    });
    match created {
        Some(vid) => Err(LocyError::EvaluationError {
            message: format!(
                "DERIVE {rule} connects node {vid}, which an earlier command of this \
                 session-level program created. The program's writes are returned as a \
                 DerivedFactSet that tx.apply() replays, and the replay creates that node \
                 under a new id, so this DERIVE could not find it. Run the program with \
                 tx.locy(), or apply the creating command's facts before deriving from them."
            ),
        }),
        None => Ok(()),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Threads the program, adapter, current facts, provenance and the session path's collection state into one command"
)]
fn dispatch_native_command<'a>(
    cmd: &'a CompiledCommand,
    program: &'a CompiledProgram,
    ctx: &'a NativeExecutionAdapter<'a>,
    config: &'a LocyConfig,
    facts: &'a CommandFacts,
    stats: &'a mut LocyStats,
    tracker: Option<Arc<ProvenanceStore>>,
    approximate_groups: &'a HashMap<String, Vec<String>>,
    collect_derive: bool,
    collected_derives: &'a mut Vec<CollectedDeriveOutput>,
    program_start_vid: Option<u64>,
) -> std::pin::Pin<
    Box<
        dyn std::future::Future<Output = std::result::Result<DispatchOutcome, LocyError>>
            + Send
            + 'a,
    >,
> {
    Box::pin(async move {
        let orch_store = facts.store();
        match cmd {
            CompiledCommand::GoalQuery(gq) => {
                let rows = uni_query::query::df_graph::locy_query::evaluate_query(
                    gq,
                    program,
                    config,
                    orch_store,
                    &|| ctx.check_interrupt(),
                )?;
                Ok(DispatchOutcome::read(CommandResult::Query(rows)))
            }
            CompiledCommand::ExplainRule(eq) => {
                let node = uni_query::query::df_graph::locy_explain::explain_rule(
                    eq,
                    program,
                    ctx,
                    config,
                    orch_store,
                    stats,
                    tracker.as_deref(),
                    Some(approximate_groups),
                )
                .await?;
                Ok(DispatchOutcome::read(CommandResult::Explain(node)))
            }
            CompiledCommand::Assume(ca) => {
                // An ASSUME restores the state it started from, so it writes
                // nothing the following commands can see.
                let result = uni_query::query::df_graph::locy_assume::evaluate_assume(
                    ca, program, ctx, config, stats,
                )
                .await?;
                Ok(DispatchOutcome::read(result))
            }
            CompiledCommand::Abduce(aq) => {
                let result = uni_query::query::df_graph::locy_abduce::evaluate_abduce(
                    aq, program, ctx, config, orch_store, stats,
                )
                .await?;
                Ok(DispatchOutcome::read(CommandResult::Abduce(result)))
            }
            CompiledCommand::DeriveCommand(dc) => {
                if collect_derive {
                    // Session path: collect ASTs + data for deferred materialization.
                    let output = uni_query::query::df_graph::locy_derive::collect_derive_facts(
                        dc, program, ctx, orch_store,
                    )
                    .await?;
                    refuse_program_created_endpoints(
                        ctx,
                        &dc.rule_name.to_string(),
                        &output.bound_vids,
                        program_start_vid,
                    )?;
                    let affected = output.affected;

                    // Replay the mutations into the ephemeral overlay so that
                    // later commands see the derived facts. Skipped when there
                    // is no overlay (a read-only database).
                    let mut footprint = uni_locy::incremental::MutationFootprint::default();
                    if ctx.tx_l0_override.is_some() {
                        for query in &output.queries {
                            footprint.extend(&uni_locy::incremental::query_footprint(query));
                            ctx.execute_mutation(query.clone(), uni_common::Params::new())
                                .await?;
                        }
                    }

                    collected_derives.push(output);
                    Ok(DispatchOutcome {
                        result: CommandResult::Derive { affected },
                        written: (affected > 0 && ctx.tx_l0_override.is_some())
                            .then_some(footprint),
                    })
                } else {
                    // Transaction path: auto-apply mutations
                    let (affected, footprint) =
                        uni_query::query::df_graph::locy_derive::derive_command_footprint(
                            dc, program, ctx, orch_store, stats,
                        )
                        .await?;
                    Ok(DispatchOutcome {
                        result: CommandResult::Derive { affected },
                        written: (affected > 0).then_some(footprint),
                    })
                }
            }
            CompiledCommand::Cypher(q) => {
                let rows = ctx.execute_cypher_read(q.clone()).await?;
                stats.queries_executed += 1;
                let written = uni_locy::incremental::command_write_footprint(q);
                if collect_derive && written.is_some() {
                    // A session program's write is returned with its DERIVE
                    // output, in program order, for `tx.apply` to replay.
                    collected_derives.push(CollectedDeriveOutput {
                        queries: vec![q.clone()],
                        vertices: HashMap::new(),
                        edges: Vec::new(),
                        affected: 0,
                        bound_vids: std::collections::BTreeSet::new(),
                    });
                }
                Ok(DispatchOutcome {
                    result: CommandResult::Cypher(rows),
                    written,
                })
            }
            CompiledCommand::Calibrate(cc) => {
                // Before the program's first write, CALIBRATE runs inline in
                // `run_program`. After it, here, so its collection query sees
                // the state the earlier commands left.
                let model = program.model_catalog.get(&cc.model_name).ok_or_else(|| {
                    LocyError::EvaluationError {
                        message: format!("CALIBRATE: unknown model '{}'", cc.model_name),
                    }
                })?;
                let query = uni_query::query::df_graph::locy_calibrate::calibrate_collection_query(
                    cc, model,
                );
                let rows = ctx.execute_cypher_read(query).await?;
                let result = uni_query::query::df_graph::locy_calibrate::run_calibrate(
                    cc,
                    &program.model_catalog,
                    &Arc::new(config.classifier_registry.clone()),
                    rows,
                )
                .await
                .map_err(|e| LocyError::EvaluationError {
                    message: format!("CALIBRATE error: {e}"),
                })?;
                Ok(DispatchOutcome::read(CommandResult::Calibrate(result)))
            }
            CompiledCommand::Validate(cv) => {
                // Before the program's first write, VALIDATE runs inline in
                // `run_program`. After it, here, against the facts and the
                // graph of the state the earlier commands left.
                let rule_key_cols: Vec<String> = program
                    .rule_catalog
                    .get(&cv.rule_name)
                    .map(|r| {
                        r.yield_schema
                            .iter()
                            .filter(|c| c.is_key)
                            .map(|c| c.name.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let query = uni_query::query::df_graph::locy_validate::validate_collection_query(
                    cv,
                    &rule_key_cols,
                );
                let target_rows = ctx.execute_cypher_read(query).await?;
                let rule_facts: Vec<FactRow> = facts
                    .raw()
                    .and_then(|raw| raw.get(&cv.rule_name))
                    .map(|batches| record_batches_to_locy_rows(batches))
                    .transpose()?
                    .unwrap_or_default();
                let ids = facts
                    .raw()
                    .and_then(|raw| raw.get(&cv.rule_name))
                    .map(|batches| uni_query::query::df_graph::locy_validate::id_columns(batches))
                    .unwrap_or_default();
                let result = uni_query::query::df_graph::locy_validate::run_validate(
                    cv,
                    &rule_key_cols,
                    &ids,
                    &rule_facts,
                    target_rows,
                )
                .map_err(|e| LocyError::EvaluationError {
                    message: format!("VALIDATE error: {e}"),
                })?;
                Ok(DispatchOutcome::read(CommandResult::Validate(result)))
            }
        }
    })
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Collect the distinct VIDs appearing under `vid_columns` across `rows`.
fn unique_vids_in(rows: &[FactRow], vid_columns: &HashSet<String>) -> HashSet<i64> {
    rows.iter()
        .flat_map(|row| {
            vid_columns.iter().filter_map(|col| {
                if let Some(Value::Int(vid)) = row.get(col) {
                    Some(*vid)
                } else {
                    None
                }
            })
        })
        .collect()
}

/// A rule's entity-ID columns (`UInt64`) and which ID space each holds.
fn entity_id_columns(
    batches: &[arrow_array::RecordBatch],
    edges: Option<&HashSet<String>>,
) -> HashMap<String, EntityKind> {
    batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .filter(|f| *f.data_type() == arrow_schema::DataType::UInt64)
                .map(|f| {
                    let kind = if edges.is_some_and(|e| e.contains(f.name())) {
                        EntityKind::Edge
                    } else {
                        EntityKind::Node
                    };
                    (f.name().clone(), kind)
                })
                .collect()
        })
        .unwrap_or_default()
}

impl NativeExecutionAdapter<'_> {
    /// Resolve entity IDs of one kind: VIDs by [`lookup_vertices`], EIDs by
    /// [`lookup_edges`].
    ///
    /// IDs that do not resolve are absent from the map; the caller decides
    /// whether that is an error.
    async fn lookup_entities_by_id(
        &self,
        ids: &[u64],
        kind: EntityKind,
    ) -> std::result::Result<HashMap<u64, Value>, LocyError> {
        let ids: HashSet<i64> = ids
            .iter()
            .filter_map(|&id| i64::try_from(id).ok())
            .collect();
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let ctx = self.lookup_ctx();
        let found = match kind {
            EntityKind::Node => lookup_vertices(&ids, &ctx, &self.session_ctx).await,
            EntityKind::Edge => lookup_edges(&ids, &ctx).await,
        };
        found
            .map(|map| {
                map.into_iter()
                    .filter_map(|(id, entity)| u64::try_from(id).ok().map(|id| (id, entity)))
                    .collect()
            })
            .map_err(|message| LocyError::EvaluationError {
                message: format!("entity lookup failed: {message}"),
            })
    }
}

/// Which ID space a fact column's integers belong to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EntityKind {
    Node,
    Edge,
}

/// Replace every ID-valued cell under `columns` with its resolved entity,
/// leaving cells whose ID did not resolve untouched.
fn substitute_entities(
    rows: Vec<FactRow>,
    columns: &HashMap<String, EntityKind>,
    resolved: &HashMap<EntityKind, &HashMap<i64, Value>>,
) -> Vec<FactRow> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(k, v)| {
                    if let Some(kind) = columns.get(&k)
                        && let Value::Int(id) = &v
                    {
                        let new_v = resolved
                            .get(kind)
                            .and_then(|m| m.get(id))
                            .cloned()
                            .unwrap_or(v);
                        return (k, new_v);
                    }
                    (k, v)
                })
                .collect()
        })
        .collect()
}

/// Minimum wall-clock budget granted to a VID hydration lookup.
///
/// Hydration is bounded work — one lookup per entity kind over a known ID
/// list — but it runs *after* the fixpoint, so it inherits whatever is left of
/// the evaluation deadline. A fixpoint that consumed the budget used to leave
/// hydration racing a few microseconds, and the resulting timeout was swallowed:
/// the rule's KEY columns silently stayed raw integers while every other rule in
/// the same run came back as `Value::Node`. The encoding of a result must not
/// depend on timing, so an inherited remainder below this floor is raised to it.
/// A caller whose deadline is already more generous keeps their own.
const VID_HYDRATION_MIN_BUDGET: Duration = Duration::from_secs(30);

/// Resolve EIDs to `Value::Edge`s by looking up exactly those relationships.
///
/// The relationship counterpart of [`lookup_vertices`]. This used to run
/// `MATCH ()-[entity]->() WHERE id(entity) IN [...]`, which has no EID
/// pushdown: it walked every vertex and every relationship of the graph and
/// tested each against the whole literal list, O(E × |eids|) — 1.15 s for 8k
/// EIDs. Now:
///
/// - endpoints and type come from `StorageManager::lookup_edges_by_eids` — the
///   L0 chain (transaction, hypothetical and pending-flush buffers, with their
///   tombstones), then the main edges table read by `_eid` through the
///   context's storage, which is the fork's branch on a fork and is bounded by
///   the snapshot's version when pinned. Under a read-write transaction every
///   requested EID joins the SSI read set there;
/// - properties come from `PropertyManager::get_batch_edge_props` with
///   `_all_props`, hinted with the types just resolved — the call the Cypher
///   traversal makes to materialise `RETURN r`, so both read the same tiers
///   with the same precedence.
///
/// The entity is the `_eid` / `_type` / `_src` / `_dst` / `_all_props` map
/// canonicalised by [`Value::canonical_entity`], with endpoints in stored
/// orientation, as `MATCH ()-[r]->()` binds them.
///
/// # Errors
///
/// Returns a description of the failure if either read fails. EIDs that do not
/// resolve are absent from the map; the caller decides whether that is a
/// failure.
async fn lookup_edges(
    ids: &HashSet<i64>,
    graph_ctx: &Arc<uni_query::query::df_graph::GraphExecutionContext>,
) -> std::result::Result<HashMap<i64, Value>, String> {
    use uni_common::core::id::{Eid, Vid};

    let eids: Vec<Eid> = ids
        .iter()
        .filter_map(|&id| u64::try_from(id).ok())
        .map(Eid::from)
        .collect();
    if eids.is_empty() {
        return Ok(HashMap::new());
    }
    let query_ctx = graph_ctx.query_context();
    let records = graph_ctx
        .storage()
        .lookup_edges_by_eids(&eids, Some(&query_ctx))
        .await
        .map_err(|e| format!("EID lookup failed: {e}"))?;
    if records.is_empty() {
        return Ok(HashMap::new());
    }
    let found: Vec<Eid> = records.keys().copied().collect();
    let types: Vec<String> = records
        .values()
        .map(|r| r.edge_type.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let mut props = graph_ctx
        .property_manager()
        .get_batch_edge_props(&found, &["_all_props"], Some(&types), Some(&query_ctx))
        .await
        .map_err(|e| format!("EID lookup failed to read properties: {e}"))?;

    let mut resolved = HashMap::with_capacity(records.len());
    for (eid, record) in records {
        let id = i64::try_from(eid.as_u64())
            .map_err(|_| format!("EID lookup: {eid:?} does not fit an Int"))?;
        let endpoint = |vid: Vid| {
            i64::try_from(vid.as_u64())
                .map(Value::Int)
                .map_err(|_| format!("EID lookup: endpoint {vid:?} does not fit an Int"))
        };
        let properties = props.remove(&Vid::from(eid.as_u64())).unwrap_or_default();
        let entity = HashMap::from([
            ("_eid".to_string(), Value::Int(id)),
            ("_type".to_string(), Value::String(record.edge_type)),
            ("_src".to_string(), endpoint(record.src_vid)?),
            ("_dst".to_string(), endpoint(record.dst_vid)?),
            ("_all_props".to_string(), Value::Map(properties)),
        ]);
        resolved.insert(id, Value::Map(entity).canonical_entity());
    }
    Ok(resolved)
}

/// Resolve VIDs to `Value::Node`s by scanning exactly those vertices.
///
/// This is the same scan `MATCH (entity) WHERE id(entity) IN [...] RETURN
/// entity` plans — a label-less vertex scan with the VID list pushed down to
/// Lance and to L0 — without the two costs that statement adds on top. The
/// statement had to be parsed with every VID as a literal (130 ms for 8k VIDs),
/// and its residual `FilterExec` re-evaluated the `IN` per row against the
/// whole list, O(N²): 38.6 ms → 585.8 ms for 2k → 8k VIDs while the scan
/// beneath it went 5.7 ms → 19.6 ms. The scan already returns only the listed
/// VIDs, and a filter can only remove rows, so dropping it changes no answer:
/// anything not asked for is ignored when the result is substituted.
///
/// The node is built the way the Cypher read path builds it: the scan's
/// `_vid`, `_labels` and `_all_props` columns, decoded by `arrow_to_value`, as
/// an entity map canonicalised by [`Value::canonical_entity`]. Visibility is
/// the scan's, so `graph_ctx` decides it: its L0 chain (transaction and
/// hypothetical overlays included), its storage (pinned snapshot, fork branch)
/// and its tombstones.
///
/// # Errors
///
/// Returns a description of the failure if the scan cannot run or its output
/// cannot be decoded. VIDs that do not resolve are absent from the map.
async fn lookup_vertices(
    ids: &HashSet<i64>,
    graph_ctx: &Arc<uni_query::query::df_graph::GraphExecutionContext>,
    session_ctx: &Arc<parking_lot::RwLock<datafusion::prelude::SessionContext>>,
) -> std::result::Result<HashMap<i64, Value>, String> {
    use datafusion::physical_plan::ExecutionPlan;
    use uni_query::query::df_graph::{GraphScanExec, ReadSetRecordingExec};

    const VARIABLE: &str = "entity";
    let vids: Vec<u64> = ids
        .iter()
        .filter_map(|&id| u64::try_from(id).ok())
        .collect();
    if vids.is_empty() {
        return Ok(HashMap::new());
    }
    let scan: Arc<dyn ExecutionPlan> = Arc::new(
        GraphScanExec::new_schemaless_all_scan(
            graph_ctx.clone(),
            VARIABLE,
            vec!["_all_props".to_string()],
            None,
        )
        .with_vid_list_filter(vids),
    );
    // Inside a transaction the planner wraps every scan so the rows it returns
    // join the SSI read set; this read is no exception.
    let records_reads = graph_ctx
        .l0_context()
        .transaction_l0
        .as_ref()
        .is_some_and(|l0| l0.read().occ_read_set.is_some());
    let plan: Arc<dyn ExecutionPlan> = if records_reads {
        Arc::new(ReadSetRecordingExec::new(scan, graph_ctx.clone(), VARIABLE))
    } else {
        scan
    };
    let task_ctx = session_ctx.read().task_ctx();
    let batches = datafusion::physical_plan::collect(plan, task_ctx)
        .await
        .map_err(|e| format!("VID lookup failed to execute: {e}"))?;

    let mut resolved = HashMap::with_capacity(ids.len());
    for batch in &batches {
        let column = |field: &str| {
            batch
                .column_by_name(&format!("{VARIABLE}.{field}"))
                .ok_or_else(|| format!("VID lookup: scan output lacks `{VARIABLE}.{field}`"))
        };
        let (vid_col, labels_col, props_col) =
            (column("_vid")?, column("_labels")?, column("_all_props")?);
        for row in 0..batch.num_rows() {
            let decode = |col: &arrow_array::ArrayRef| {
                uni_store::storage::arrow_convert::arrow_to_value(col.as_ref(), row, None)
                    .map_err(|e| format!("VID lookup failed to decode: {e}"))
            };
            let vid = decode(vid_col)?;
            let Value::Int(id) = vid else {
                return Err(format!("VID lookup: `_vid` decoded as {vid:?}"));
            };
            let entity = HashMap::from([
                ("_vid".to_string(), vid),
                ("_labels".to_string(), decode(labels_col)?),
                ("_all_props".to_string(), decode(props_col)?),
            ]);
            resolved.insert(id, Value::Map(entity).canonical_entity());
        }
    }
    Ok(resolved)
}

/// Hydrate raw VID and EID columns in `derived` into `Value::Node` and
/// `Value::Edge` objects.
///
/// A rule's facts carry a node as its VID and a single-hop relationship as its
/// EID, both `UInt64`; `rule_catalog` says which columns hold relationships
/// (`uni_locy::entity_columns`), since the two ID spaces overlap and resolving
/// an EID as a VID would substitute an unrelated node.
///
/// Returns the enriched rows and any warnings describing rules whose hydration
/// could not complete; those rules keep integer IDs, and the warning is how a
/// caller learns the shape it got is not the shape it expected.
///
/// With a `deadline` (a program that may not return partial facts), the
/// lookups run under it, and once it passed the hydration stops with
/// [`DeadlinePassed`]: such a program fails with `Timeout` anyway. Without
/// one, the lookups get at least [`VID_HYDRATION_MIN_BUDGET`], so the facts
/// an `allow_partial` program returns are hydrated whatever the timing.
async fn enrich_vids_with_nodes(
    native_store: &uni_query::query::df_graph::DerivedStore,
    rule_catalog: &HashMap<String, uni_locy::types::CompiledRule>,
    derived: HashMap<String, Vec<FactRow>>,
    graph_ctx: &Arc<uni_query::query::df_graph::GraphExecutionContext>,
    session_ctx: &Arc<parking_lot::RwLock<datafusion::prelude::SessionContext>>,
    deadline: Option<Instant>,
) -> std::result::Result<(HashMap<String, Vec<FactRow>>, Vec<RuntimeWarning>), DeadlinePassed> {
    let mut enriched = HashMap::new();
    let mut warnings: Vec<RuntimeWarning> = Vec::new();
    let edge_columns = uni_locy::entity_columns::edge_columns(rule_catalog);
    let passed = || deadline.is_some_and(|d| Instant::now() >= d);
    if passed() {
        return Err(DeadlinePassed);
    }

    // Give the bounded lookup a usable budget when the inherited one is spent.
    let now = std::time::Instant::now();
    let floor = now + VID_HYDRATION_MIN_BUDGET;
    // `None` means "no deadline at all" and must stay unbounded — only an
    // inherited deadline too small for the bounded lookup is raised to the floor.
    let enrich_ctx: Arc<uni_query::query::df_graph::GraphExecutionContext> =
        match (deadline, graph_ctx.deadline_for_host()) {
            (Some(d), _) => Arc::new((**graph_ctx).clone().with_deadline(d)),
            (None, Some(d)) if d < floor => Arc::new((**graph_ctx).clone().with_deadline(floor)),
            _ => graph_ctx.clone(),
        };

    // Every rule's ID columns, then the union of every rule's IDs per kind: one
    // lookup per kind for the whole store rather than one per rule, so a vertex
    // that several rules derive is read once.
    let id_columns: HashMap<String, HashMap<String, EntityKind>> = derived
        .keys()
        .map(|name| {
            let columns = entity_id_columns(
                native_store.get(name).map_or(&[][..], Vec::as_slice),
                edge_columns.get(name),
            );
            (name.clone(), columns)
        })
        .collect();
    let ids_of = |rows: &[FactRow], columns: &HashMap<String, EntityKind>, kind: EntityKind| {
        let of_kind: HashSet<String> = columns
            .iter()
            .filter(|(_, k)| **k == kind)
            .map(|(c, _)| c.clone())
            .collect();
        unique_vids_in(rows, &of_kind)
    };
    let mut wanted: HashMap<EntityKind, HashSet<i64>> = HashMap::new();
    for (name, rows) in &derived {
        for kind in [EntityKind::Node, EntityKind::Edge] {
            let ids = ids_of(rows, &id_columns[name], kind);
            if !ids.is_empty() {
                wanted.entry(kind).or_default().extend(ids);
            }
        }
    }
    let mut lookups: HashMap<EntityKind, std::result::Result<HashMap<i64, Value>, String>> =
        HashMap::new();
    for (kind, ids) in &wanted {
        let lookup = match kind {
            EntityKind::Node => lookup_vertices(ids, &enrich_ctx, session_ctx).await,
            EntityKind::Edge => lookup_edges(ids, &enrich_ctx).await,
        };
        // A lookup the deadline stopped is the program's cut, not a rule
        // left unhydrated.
        if lookup.is_err() && passed() {
            return Err(DeadlinePassed);
        }
        lookups.insert(*kind, lookup);
    }

    for (name, rows) in derived {
        let columns = &id_columns[&name];
        let mut resolved: HashMap<EntityKind, &HashMap<i64, Value>> = HashMap::new();
        // Why every failure is recorded: an unhydrated rule is indistinguishable
        // from an empty one to a caller doing `hasattr(r, "properties")`, so a
        // swallowed error here reads downstream as "no rows matched".
        let mut failures: Vec<String> = Vec::new();
        for kind in [EntityKind::Node, EntityKind::Edge] {
            let ids = ids_of(&rows, columns, kind);
            if ids.is_empty() {
                continue;
            }
            let what = match kind {
                EntityKind::Node => "VID",
                EntityKind::Edge => "EID",
            };
            match lookups.get(&kind) {
                // All or nothing per rule and kind, as when each rule ran its
                // own lookup: a rule is never returned half hydrated.
                Some(Ok(map)) => {
                    let found = ids.iter().filter(|id| map.contains_key(id)).count();
                    if found == ids.len() {
                        resolved.insert(kind, map);
                    } else {
                        failures.push(format!(
                            "{what} lookup resolved {found}/{} entities",
                            ids.len()
                        ));
                    }
                }
                Some(Err(message)) => failures.push(message.clone()),
                None => failures.push(format!("{what} lookup did not run")),
            }
        }

        for message in failures {
            tracing::warn!(rule = %name, "{message}; KEY columns keep raw IDs");
            warnings.push(RuntimeWarning {
                code: RuntimeWarningCode::EntityHydrationIncomplete,
                message: format!("{message}; KEY columns keep raw IDs"),
                rule_name: name.clone(),
                variable_count: None,
                key_group: None,
                probability: None,
            });
        }

        let rows = substitute_entities(rows, columns, &resolved);
        enriched.insert(name, rows);
    }

    Ok((enriched, warnings))
}

/// States an interrupted evaluation's diagnostics in the program's own rules.
///
/// A generated rule (a goal-directed copy or magic rule) is named by the rule
/// it was generated from. A rule the rewrite pruned is listed as skipped: it
/// was not evaluated, and is not derived later — full evaluation would have
/// reached it with what remained of the budget, or not at all, and a later
/// derivation with a fresh budget could not tell which.
fn name_program_rules(
    detail: &mut uni_common::LocyIncomplete,
    origins: &HashMap<String, String>,
    pruned: &[String],
) {
    fn rename(names: &mut Vec<String>, origins: &HashMap<String, String>) {
        let mut out: Vec<String> = Vec::with_capacity(names.len());
        for name in names.drain(..) {
            let name = origins.get(&name).cloned().unwrap_or(name);
            if !out.contains(&name) {
                out.push(name);
            }
        }
        *names = out;
    }
    rename(&mut detail.incomplete_rules, origins);
    rename(&mut detail.skipped_rules, origins);
    rename(&mut detail.complement_rules_affected, origins);
    for rule in pruned {
        if !detail.incomplete_rules.contains(rule) && !detail.skipped_rules.contains(rule) {
            detail.skipped_rules.push(rule.clone());
        }
    }
    // A rule whose generated copy was cut short is incomplete, not skipped.
    let incomplete = detail.incomplete_rules.clone();
    detail.skipped_rules.retain(|r| !incomplete.contains(r));
}

/// `error`, with an interrupted evaluation's diagnostics stated in the
/// program's own rules ([`name_program_rules`]).
fn in_program_rules(
    error: UniError,
    origins: &HashMap<String, String>,
    pruned: &[String],
) -> UniError {
    match error {
        UniError::LocyIncomplete { mut detail } => {
            name_program_rules(&mut detail, origins, pruned);
            UniError::LocyIncomplete { detail }
        }
        other => other,
    }
}

/// Derives the rules a [`uni_locy::GoalDirected::Auto`] evaluation left out,
/// after it returned, in the state it read.
///
/// Holds what the evaluation read: the pinned snapshot (released when the
/// facts are cached or the result dropped), the program restricted to the
/// left-out rules and what they reference, and the configuration with its
/// limits. The derivation is a full evaluation of that program
/// ([`uni_locy::GoalDirected::Off`]) under a fresh budget of the same size
/// and the same memory bound; a cut-short derivation fails rather than
/// returning partial facts. It is cancelled by the caller's own token, not by
/// the session's, which may have been cancelled and replaced since. It runs
/// rules of a program already authorized as a whole, so it is not authorized
/// again.
struct SnapshotMaterializer {
    db: std::sync::Weak<crate::api::UniInner>,
    program: DropOnStack<CompiledProgram>,
    /// The stack the evaluation had, which the derivation needs too.
    stack: usize,
    config: LocyConfig,
    read_snapshot: Option<uni_store::runtime::SnapshotView>,
    /// The state the snapshot was taken of. An open snapshot keeps a restore
    /// out, unless it was taken when one had looked for open ones already.
    state_seen: SeenState,
    cancel: crate::api::impl_query::CancelScope,
    max_memory: Option<usize>,
    /// The plugin context the evaluation ran under, re-installed for the
    /// derivation.
    plugins: uni_query::PluginContext,
    /// What the derivation had to say.
    notices: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl uni_locy::DerivedMaterializer for SnapshotMaterializer {
    async fn materialize(&self, _rules: &[String]) -> Result<uni_locy::Materialized> {
        // Test seam: the derivation fails (`return`) as a timeout or memory
        // bound would, so the failure path is exercised deterministically.
        fail::fail_point!("locy::lazy-derive", |_| {
            Err(UniError::Internal(anyhow::anyhow!(
                "injected failure deriving left-out rules"
            )))
        });
        let db = self.db.upgrade().ok_or_else(|| UniError::InvalidArgument {
            arg: "LocyResult".to_string(),
            message: "the rules this result derives on first access cannot be derived: \
                      the database it was evaluated on is closed"
                .to_string(),
        })?;
        // Counters and a memory pool of its own: the derivation is a statement
        // of its own, run after the evaluation's statement (and its pool) has
        // finished, under the same memory limit.
        let engine = LocyEngine {
            read_snapshot: self.read_snapshot.clone(),
            max_memory: self.max_memory,
            ..LocyEngine::new(
                &db,
                // Already merged into the program.
                &db.locy_rule_registry,
                self.cancel.clone(),
                self.plugins.clone(),
            )
        };
        let run = OnStack::new(
            async {
                tokio::select! {
                    biased;
                    () = engine.cancel.cancelled() => Err(UniError::Cancelled),
                    res = engine.evaluate_compiled_capturing_inner(
                        self.program.clone(),
                        &self.config,
                        None,
                    ) => res,
                }
            },
            self.stack,
        );
        self.state_seen.check()?;
        let result = whole(&self.state_seen, self.plugins.scope(run).await)?;
        let mut inner = result.into_inner();
        let warnings = std::mem::take(&mut inner.warnings);
        *self.notices.lock().unwrap() = inner.notices();
        Ok(uni_locy::Materialized {
            facts: inner.into_evaluated_rules(),
            warnings,
        })
    }

    fn notices(&self) -> Vec<String> {
        self.notices.lock().unwrap().clone()
    }
}

#[allow(clippy::too_many_arguments)]
fn build_locy_result(
    derived: HashMap<String, Vec<FactRow>>,
    command_results: Vec<CommandResult>,
    compiled: &CompiledProgram,
    evaluation_time: Duration,
    plan_time: Duration,
    mut orchestrator_stats: LocyStats,
    warnings: Vec<RuntimeWarning>,
    notices: Vec<String>,
    approximate_groups: HashMap<String, Vec<String>>,
    derived_fact_set: Option<DerivedFactSet>,
    incomplete: Option<uni_common::LocyIncomplete>,
    counters: uni_store::CounterSnapshot,
    lazy: Option<uni_locy::LazyDerived>,
    derived_facts: usize,
) -> LocyResult {
    // The goal-directed rewrite's copies and magic rules are evaluation
    // detail, not rules of the program.
    let mut derived = derived;
    derived.retain(|name, _| !uni_locy::magic::is_goal_directed_rule(name));
    let total_facts: usize = derived.values().map(|v| v.len()).sum();
    // Reflect how far evaluation actually got: the full count for a complete
    // run, or the recorded completed-strata count when it was cut short.
    orchestrator_stats.strata_evaluated = incomplete
        .as_ref()
        .map_or(compiled.strata.len(), |d| d.completed_strata);
    // Every derived fact counts, whether `returned_rules` returns it or not.
    orchestrator_stats.derived_nodes = derived_facts;
    orchestrator_stats.evaluation_time = evaluation_time;

    let mut inner = uni_locy::LocyResult::with_derived(derived).with_notices(notices);
    inner.stats = orchestrator_stats;
    inner.command_results = command_results;
    inner.warnings = warnings;
    inner.compile_warnings = compiled.warnings.clone();
    inner.approximate_groups = approximate_groups;
    inner.derived_fact_set = derived_fact_set;
    inner.incomplete = incomplete;
    if let Some(lazy) = lazy {
        inner = inner.with_lazy_derived(lazy);
    }
    // The counters are one `Arc` of atomics shared by the whole evaluation, so
    // this total already spans every fixpoint iteration — there is nothing to
    // sum here. They were ticking all along; only the harvest was missing, so
    // `metrics().rows_scanned` read 0 however much the rules scanned.
    // `evaluation_time` spans planning too; `exec_time` is what follows it,
    // so `plan_time + exec_time = total_time` as for a Cypher query.
    let mut metrics = QueryMetrics {
        total_time: evaluation_time,
        plan_time,
        exec_time: evaluation_time.saturating_sub(plan_time),
        rows_returned: total_facts,
        ..Default::default()
    };
    metrics.apply_counters(&counters);
    LocyResult::new(inner, metrics)
}

/// The budget a conversion or hydration ran out of: its deadline passed
/// before it finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DeadlinePassed;

/// Why a store's facts could not be converted to rows.
#[derive(Debug)]
enum RowsError {
    /// The budget ran out first.
    DeadlinePassed,
    /// A fact did not decode.
    Decode(LocyError),
}

impl RowsError {
    fn into_uni(self, limits: LocyLimits) -> UniError {
        match self {
            Self::DeadlinePassed => budget_spent(limits),
            Self::Decode(e) => map_runtime_error(e, limits),
        }
    }
}

/// `native`'s facts as rows, for the commands and the result.
///
/// With a `deadline` (a program that may not return partial facts), the
/// conversion checks it before each batch and stops once it passed: such a
/// program then fails with `Timeout` anyway, so finishing the conversion
/// first only made it fail late. Under `allow_partial` the facts are
/// returned complete, as documented, so no deadline is given.
///
/// `only` restricts the conversion to the named rules; the others are absent
/// from the store.
fn native_store_to_row_store(
    native: &uni_query::query::df_graph::DerivedStore,
    compiled: &CompiledProgram,
    deadline: Option<Instant>,
    only: Option<&HashSet<String>>,
) -> std::result::Result<RowStore, RowsError> {
    let mut result = RowStore::new();
    for name in native.rule_names() {
        if only.is_some_and(|rules| !rules.contains(name)) {
            continue;
        }
        if let Some(batches) = native.get(name) {
            let mut rows = Vec::new();
            for batch in batches {
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    return Err(RowsError::DeadlinePassed);
                }
                rows.extend(
                    record_batches_to_locy_rows(std::slice::from_ref(batch))
                        .map_err(RowsError::Decode)?,
                );
            }
            let rule = compiled.rule_catalog.get(name);
            let columns: Vec<String> = rule
                .map(|r| r.yield_schema.iter().map(|yc| yc.name.clone()).collect())
                .unwrap_or_else(|| {
                    rows.first()
                        .map(|r| r.keys().cloned().collect())
                        .unwrap_or_default()
                });
            result.insert(name.to_string(), RowRelation::new(columns, rows));
        }
    }
    Ok(result)
}

// ── Error mapping ──────────────────────────────────────────────────────────

fn map_parse_error(e: uni_cypher::ParseError) -> UniError {
    UniError::Parse {
        message: format!("LocyParseError: {e}"),
        position: None,
        line: None,
        column: None,
        context: None,
    }
}

/// What the message of a program that does not compile starts with.
const COMPILE_ERROR: &str = "LocyCompileError: ";

pub(crate) fn map_compile_error(e: LocyCompileError) -> UniError {
    UniError::Query {
        message: format!("{COMPILE_ERROR}{e}"),
        query: None,
    }
}

/// Whether `error` says that a Locy program does not compile.
///
/// Such a program is refused with [`UniError::Query`] before it runs anything.
///
/// # Examples
///
/// ```
/// # #[tokio::main]
/// # async fn main() -> Result<(), uni_db::UniError> {
/// use uni_db::locy::is_compile_error;
///
/// let session = uni_db::Uni::in_memory().build().await?.session();
/// assert!(is_compile_error(&session.compile_locy("QUERY nope").unwrap_err()));
/// assert!(!is_compile_error(&session.query("RETURN 1 / 0").await.unwrap_err()));
/// # Ok(())
/// # }
/// ```
#[must_use]
pub fn is_compile_error(error: &UniError) -> bool {
    matches!(error, UniError::Query { message, .. } if message.starts_with(COMPILE_ERROR))
}

/// The budgets a Locy evaluation's executor runs under.
///
/// Carried to the error mappers so a refusal reports the limit it hit: the
/// operator that trips a deadline or a pool reservation cannot know it.
#[derive(Debug, Clone, Copy)]
struct LocyLimits {
    /// The deadline every operator checks (`UniConfig::query_timeout` as
    /// resolved by [`LocyEngine::executor_config`]).
    timeout: std::time::Duration,
    /// The executor's memory pool (`max_query_memory`).
    max_query_memory: usize,
    /// A single derived relation's budget (`LocyConfig::max_derived_bytes`).
    max_derived_bytes: usize,
}

impl LocyLimits {
    fn new(executor_config: &uni_common::UniConfig, locy: &LocyConfig) -> Self {
        Self {
            timeout: executor_config.query_timeout,
            max_query_memory: executor_config.max_query_memory,
            max_derived_bytes: locy.max_derived_bytes,
        }
    }
}

fn map_runtime_error(e: LocyError, limits: LocyLimits) -> UniError {
    match e {
        LocyError::SavepointFailed { ref message } => UniError::Transaction {
            message: format!("LocyRuntimeError: {message}"),
        },
        // A command's own budget check. The same condition the operator
        // deadline reports as `Timeout`, so it must not surface as a failed
        // program merely because a different layer noticed it (#289).
        LocyError::Timeout { limit, .. } => UniError::Timeout {
            timeout_ms: u64::try_from(limit.as_millis()).unwrap_or(u64::MAX),
        },
        // A re-evaluation cut short: the same report the program's own
        // cut-short run gives.
        LocyError::Incomplete { detail } => UniError::LocyIncomplete { detail },
        e @ LocyError::ModelCalibrationNotRegistered { .. } => calibration_contract_error(e),
        // A typed engine error raised under the program: its own variant.
        LocyError::Engine(engine) => match UniError::recover(engine.as_error()) {
            Some(typed) => typed,
            None => map_native_df_error(LocyError::Engine(engine), limits),
        },
        other => map_native_df_error(other, limits),
    }
}

/// Map an error from the Locy executor to a `UniError`.
///
/// A typed engine error behind `e` (a write's constraint violation, an option
/// refusal, a policy denial) is returned as its own variant. A program
/// refused for cost — deadline, cancellation, the operator memory pool, a
/// derived relation's `max_derived_bytes` — gets the typed variant the
/// Cypher path raises for the same condition; those conditions are raised as
/// text by the operators. Everything else is a failed program and stays
/// `UniError::Query` (#289).
fn map_native_df_error<E>(e: E, limits: LocyLimits) -> UniError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    if let Some(typed) = uni_query::typed_error::recover(&e) {
        return typed;
    }
    let msg = e.to_string();
    if msg.contains(uni_query::query::df_graph::locy_errors::DERIVED_BYTES_LIMIT_MARKER) {
        return UniError::MemoryLimitExceeded {
            limit_bytes: limits.max_derived_bytes,
            message: msg,
        };
    }
    if let Some(refusal) = crate::api::impl_query::classify_limit_refusal(
        &msg,
        limits.timeout,
        limits.max_query_memory,
    ) {
        return refusal;
    }
    UniError::Query {
        message: format!("LocyRuntimeError: {msg}"),
        query: None,
    }
}
