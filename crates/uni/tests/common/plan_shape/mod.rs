// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Session-level wrappers for physical-operator assertions.
//!
//! The comparison core lives in `uni_query::plan_shape` so both this crate's
//! tests and `uni-query`'s can use it — `uni-query` cannot dev-depend on `uni`
//! (that is a dependency cycle), but `uni` depends on `uni-query`, so the
//! string logic goes in the lower crate and each side keeps a thin wrapper that
//! knows how to obtain a `ProfileOutput`.
//!
//! # Retrofit recipe
//!
//! The work-list is `docs/testing/silent-downgrades-2026-08-15.md`, which
//! catalogues the 29 planner sites where an optimization falls back to a
//! result-identical path. Note it also records what this module **cannot** reach:
//! five of those sites are logical-plan rewrites that never produce a distinct
//! physical operator name, so [`assert_plan_uses`] has nothing to match on.
//!
//! 1. Find a query that should emit `FooExec`, and read the guard conditions at
//!    its construction site in `df_planner.rs` — the fixture shape is usually
//!    load-bearing (a bare-variable projection, a `WHERE` on the probe side, or
//!    running inside a transaction can each silently defeat an optimization).
//! 2. Write the test **next to the feature it belongs to**, not here.
//! 3. Call [`assert_plan_uses`].
//! 4. **If the operator is an optimization with a fallback, the negative twin is
//!    mandatory**: a second query outside the guard conditions, asserting the
//!    operator is absent *and* the fallback present. Template:
//!    `sparse_scoring.rs:277/296`.
//! 5. Keep the existing result assertions. `assert_plan_uses` proves it ran;
//!    the bag proves it ran *correctly*. Neither substitutes for the other.
//! 6. Flip the row in `plan_shape/registry.rs` to `Proven` in the same change —
//!    the gate fails until you do.
//!
//! Note `profile()` **executes** the query, so these run real work; for
//! mutations use a throwaway `Uni::in_memory()`.

pub mod gate;
pub mod proofs;
pub mod registry;
pub mod scaling;

use uni_db::{Session, Transaction};
use uni_query::plan_shape;

/// Profiles `query` and checks the profile's numbers (the metrics-honesty
/// gate, RFC 2026-12-19 section 6.4): a pass-through operator reports its
/// child's rows, the root reports the result's rows, and operator times stay
/// within the wall time. Proving an operator runs is worth little if PROFILE
/// then misreports what it did.
///
/// # Panics
///
/// Panics if the query fails to execute — `profile()` runs it — or if its
/// profile's metrics are not honest.
pub async fn honest_profile(session: &Session, query: &str) -> uni_db::ProfileOutput {
    let (result, profile) = session
        .query_with(query)
        .profile()
        .await
        .unwrap_or_else(|e| panic!("profile failed for `{query}`: {e}"));
    plan_shape::assert_metrics_honest(&profile, Some(result.rows().len()), query);
    profile
}

/// Physical operator names from profiling `query`, after
/// [`honest_profile`]'s checks.
///
/// # Panics
///
/// Panics if the query fails to execute or its metrics are not honest.
pub async fn plan_ops(session: &Session, query: &str) -> Vec<String> {
    plan_shape::op_names(&honest_profile(session, query).await)
}

/// Asserts `query` runs physical operator `op`, and that `op` reported its
/// rows.
///
/// # Panics
///
/// Panics if the query fails, if `op` is absent from the executed plan or
/// reported no row count, or if the profile's metrics are not honest.
pub async fn assert_plan_uses(session: &Session, query: &str, op: &str) {
    let profile = honest_profile(session, query).await;
    plan_shape::assert_uses(&plan_shape::op_names(&profile), op, query);
    plan_shape::assert_measured(&profile.runtime_stats, op, query);
}

/// Asserts `query` does **not** run physical operator `op`.
///
/// # Panics
///
/// Panics if the query fails, or if `op` is present in the executed plan.
pub async fn assert_plan_avoids(session: &Session, query: &str, op: &str) {
    let ops = plan_ops(session, query).await;
    plan_shape::assert_avoids(&ops, op, query);
}

/// Physical operator names from profiling a Locy `program`'s clause bodies.
///
/// Locy has its own profile surface. `Session::locy_with(..).profile()` returns
/// a `LocyProfileOutput`, whose per-iteration `operators` are produced by the
/// same `collect_plan_metrics` walk Cypher's profile uses — but over each
/// rule's re-planned clause body, once per fixpoint iteration. Flattening
/// strata → rules → iterations → operators gives the same shape
/// [`plan_ops`] returns, so the ordinary matchers apply.
///
/// This reaches only what is lowered *into a clause body*. An operator the
/// evaluator builds imperatively in the post-fixpoint chain — `FoldExec`,
/// `PriorityExec` — never becomes part of a collected plan and cannot be seen
/// here however often it runs. The registry records which those are.
///
/// # Panics
///
/// Panics if the program fails to run — `profile()` evaluates it.
pub async fn locy_plan_ops(session: &Session, program: &str) -> Vec<String> {
    let (_result, profile) = session
        .locy_with(program)
        .profile()
        .await
        .unwrap_or_else(|e| panic!("locy profile failed for `{program}`: {e}"));
    assert_locy_metrics_honest(&profile.profile, program);
    let mut names: Vec<String> = locy_operators(&profile.profile)
        .map(|op| op.operator.clone())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// Every operator entry of a Locy profile: stratum-level first, then each
/// rule's iterations.
fn locy_operators(
    profile: &uni_db::locy::LocyExecProfile,
) -> impl Iterator<Item = &uni_query::OperatorStats> {
    profile.strata.iter().flat_map(|stratum| {
        // Stratum-level operators first — the fixpoint driver belongs to the
        // stratum, not to any one of its rules.
        stratum.operators.iter().chain(
            stratum
                .rules
                .iter()
                .flat_map(|rule| rule.iterations.iter())
                .flat_map(|iteration| iteration.operators.iter()),
        )
    })
}

/// The metrics-honesty gate over a Locy profile.
///
/// Each iteration's operators are checked against that iteration's wall time;
/// a stratum's own operators (the fixpoint driver) are checked for measured
/// rows only, since the driver's time includes the clause bodies it runs,
/// which are not its physical children and are reported under the rules.
///
/// # Panics
///
/// Panics listing every violation, if there is any.
pub fn assert_locy_metrics_honest(profile: &uni_db::locy::LocyExecProfile, ctx: &str) {
    let mut problems = Vec::new();
    for stratum in &profile.strata {
        for v in plan_shape::stats_violations(&stratum.operators, None, None) {
            problems.push(format!("stratum {}: {v}", stratum.index));
        }
        for rule in &stratum.rules {
            for it in &rule.iterations {
                for v in plan_shape::stats_violations(&it.operators, None, Some(it.elapsed_ms)) {
                    problems.push(format!(
                        "rule {} iteration {}: {v}",
                        rule.name, it.iteration
                    ));
                }
            }
        }
    }
    assert!(
        problems.is_empty(),
        "{ctx}: Locy PROFILE metrics are not honest:\n  {}",
        problems.join("\n  ")
    );
}

/// Asserts a Locy `program` runs physical operator `op` in some clause body,
/// and that `op` reported its rows.
///
/// # Panics
///
/// Panics if the program fails, if `op` is absent from every clause body or
/// reported no row count, or if the profile's metrics are not honest.
pub async fn assert_locy_plan_uses(session: &Session, program: &str, op: &str) {
    let (_result, profile) = session
        .locy_with(program)
        .profile()
        .await
        .unwrap_or_else(|e| panic!("locy profile failed for `{program}`: {e}"));
    assert_locy_metrics_honest(&profile.profile, program);
    let stats: Vec<_> = locy_operators(&profile.profile).cloned().collect();
    let names: Vec<String> = stats.iter().map(|op| op.operator.clone()).collect();
    plan_shape::assert_uses(&names, op, program);
    plan_shape::assert_measured(&stats, op, program);
}

/// Asserts a Locy `program` does **not** run physical operator `op`.
///
/// # Panics
///
/// Panics if the program fails, or if `op` is present in a clause body.
pub async fn assert_locy_plan_avoids(session: &Session, program: &str, op: &str) {
    let ops = locy_plan_ops(session, program).await;
    plan_shape::assert_avoids(&ops, op, program);
}

/// Physical operator names from profiling `query` inside a transaction.
///
/// The read-side [`plan_ops`] cannot reach a mutation at all: `Session::query`
/// refuses `CREATE`/`SET`/`DELETE`/`REMOVE`/`MERGE` outright, so every mutation
/// operator has to be profiled through `tx.query_with(..).profile()`.
///
/// The write-path profiler is `Transaction::execute_with(..).profile()` — on
/// `ExecuteBuilder`. `TxQueryBuilder::profile()` now exists too and is the
/// read-path counterpart, returning `(QueryResult, ProfileOutput)`; use that
/// one when the statement returns rows rather than mutating.
///
/// Callers pass the result to `uni_query::plan_shape::assert_uses` directly
/// rather than through a wrapper, so that the operator literal appears as an
/// argument to a recognised assertion helper — which is what
/// `gate::has_proof_call` accepts as evidence.
///
/// Checks the profile's metrics as [`plan_ops`] does, without the root-rows
/// comparison (a write statement returns no rows).
///
/// # Panics
///
/// Panics if the query fails — `profile()` runs it — or if its profile's
/// metrics are not honest.
pub async fn tx_plan_ops(tx: &Transaction, query: &str) -> Vec<String> {
    plan_shape::op_names(&tx_honest_profile(tx, query).await)
}

/// The profile of `query` run through `Transaction::execute_with`, after the
/// checks [`honest_profile`] makes except the root-rows comparison (a write
/// statement returns no rows).
///
/// # Panics
///
/// Panics if the query fails or its profile's metrics are not honest.
pub async fn tx_honest_profile(tx: &Transaction, query: &str) -> uni_db::ProfileOutput {
    let (_result, profile) = tx
        .execute_with(query)
        .profile()
        .await
        .unwrap_or_else(|e| panic!("tx profile failed for `{query}`: {e}"));
    plan_shape::assert_metrics_honest(&profile, None, query);
    profile
}
