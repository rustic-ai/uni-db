// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Assertions over which **physical** operators a query actually ran.
//!
//! # Why this exists
//!
//! A coverage run on 2026-08-14 found `df_graph/vid_lookup_join.rs` at **0 of
//! 441 executable lines** — while a dedicated 15-test suite written for that
//! operator was passing. Those tests assert result *bags*, and the operator's
//! whole contract is to be bag-identical to the `HashJoinExec` it replaces. So
//! no bag assertion can ever distinguish "the optimization fired and is
//! correct" from "the optimization silently fell back". The operator sat behind
//! six silent `return Ok(None)` guards, and nothing turned red.
//!
//! That is a general hazard, not one operator's bad luck: an optimization with
//! a correctness-preserving fallback is *by construction* invisible to
//! result-only tests.
//!
//! # `EXPLAIN` cannot answer this — use `PROFILE`
//!
//! [`ExplainOutput::plan_text`](crate::query::planner::ExplainOutput) is
//! `format!("{:#?}", plan)` over a **`LogicalPlan`**
//! (`planner.rs::explain_logical_plan`), produced before physical planning. It
//! can never contain a physical operator name, so
//! `plan_text.contains("VidLookupJoinExec")` is false for every query — a
//! positive assertion fails for the wrong reason and a negative one passes
//! vacuously.
//!
//! The observable that answers the question is
//! [`ProfileOutput::runtime_stats`](super::core::ProfileOutput), whose
//! `operator` field is `plan.name()` collected while walking the executed
//! physical tree (`core.rs::collect_plan_metrics`).
//!
//! Note `PROFILE` **executes** the query, so a passing positive assertion both
//! proves emission and exercises the operator.

use super::core::{OperatorStats, ProfileOutput};

/// Physical operator names from a profiled query, in post-order.
#[must_use]
pub fn op_names(profile: &ProfileOutput) -> Vec<String> {
    profile
        .runtime_stats
        .iter()
        .map(|s| s.operator.clone())
        .collect()
}

/// Asserts `op` ran.
///
/// # Panics
///
/// Panics if no operator in `ops` equals `op`.
pub fn assert_uses(ops: &[String], op: &str, ctx: &str) {
    assert!(
        ops.iter().any(|o| o == op),
        "{ctx}: expected the plan to use `{op}`, but it did not.\n  \
         operators actually run: {ops:?}\n  \
         An optimization guarded by a silent fallback looks identical in the \
         result bag whether or not it fired — which is why this asserts the \
         operator and not the rows."
    );
}

/// Asserts `op` did **not** run — the negative twin of [`assert_uses`].
///
/// Mandatory for any operator that has a fallback. Without it, a planner change
/// that makes the guard always-false leaves the positive assertion as the only
/// witness, and a single failing test is easier to "fix" than to understand.
///
/// # Panics
///
/// Panics if any operator in `ops` equals `op`.
pub fn assert_avoids(ops: &[String], op: &str, ctx: &str) {
    assert!(
        !ops.iter().any(|o| o == op),
        "{ctx}: expected the plan to avoid `{op}`, but it ran.\n  \
         operators actually run: {ops:?}"
    );
}

/// Asserts at least one of `any_of` ran, for operators with several observable
/// names (e.g. `MutationExec` reports one of five `display_name`s).
///
/// # Panics
///
/// Panics if none of `any_of` appears in `ops`.
pub fn assert_uses_any(ops: &[String], any_of: &[&str], ctx: &str) {
    assert!(
        ops.iter().any(|o| any_of.contains(&o.as_str())),
        "{ctx}: expected the plan to use one of {any_of:?}, but it used none.\n  \
         operators actually run: {ops:?}"
    );
}

/// Operators that emit exactly the rows they receive from their one child,
/// without buffering, so their row count must equal the child's.
///
/// Buffering operators (`CoalesceBatchesExec`, `RepartitionExec`) are left out:
/// under a `LIMIT` they may have pulled rows that never left them.
pub const PASS_THROUGH_OPERATORS: &[&str] = &[
    "DeadlineGuardExec",
    "DeepStackExec",
    "StatementScopeExec",
    "ReadSetRecordingExec",
    "OptionalSourceRowIdExec",
    "ProjectionExec",
];

/// Relative slack on "operator times sum to at most the wall time".
///
/// Own times are measured with the same monotonic clock as the wall time, by
/// polls nested inside the query's execution, so on a single-partition plan
/// the sum cannot exceed the wall time; the slack only absorbs clock reads at
/// the edges of the wall-time window. Measured 2026-12-19 over 637 profiles
/// (the plan-shape proofs, the #363/#364 repros and the edge-source and
/// anchored-lookup suites, on a machine at load average ~40): the largest
/// sum/wall ratio was 0.933, and no sum exceeded its wall time. The defects
/// this catches are far larger: 136 ms against 96 ms (+42%) and 107 ms
/// against 85 ms (+26%) before the fix. 5% sits well clear of both. A plan
/// that runs partitions in parallel can legitimately exceed its wall time;
/// none of the measured plans did.
pub const TIME_SUM_EPSILON: f64 = 0.05;

/// Absolute slack, in ms, on the same bound: `total_time_ms` is truncated to
/// whole milliseconds, so the true wall time can exceed it by up to 1 ms.
pub const TIME_SUM_SLACK_MS: f64 = 1.0;

/// Every way `stats` (one post-order operator walk of a physical plan)
/// contradicts itself; empty when its numbers are honest.
///
/// - a [`PASS_THROUGH_OPERATORS`] entry reports the rows its child reported,
///   when the child reported any (in post-order, a one-child node's child is
///   the entry just before it);
/// - `root_rows`, when given, equals the last (root) entry's rows;
/// - when `wall_ms` is given, the measured `time_ms` sum is at most
///   `wall_ms * (1 + TIME_SUM_EPSILON) + TIME_SUM_SLACK_MS`.
///
/// A `None` row count alone is not a violation: an operator that never ran
/// (the probe side of a join whose build side was empty) has nothing to
/// report, and DataFusion's `PlaceholderRowExec` registers no metrics. That
/// an operator under test *did* report is [`assert_measured`]'s job.
#[must_use]
pub fn stats_violations(
    stats: &[OperatorStats],
    root_rows: Option<usize>,
    wall_ms: Option<f64>,
) -> Vec<String> {
    let mut out = Vec::new();
    for (i, op) in stats.iter().enumerate() {
        if i > 0 && PASS_THROUGH_OPERATORS.contains(&op.operator.as_str()) {
            let child = &stats[i - 1];
            // A child with no row metric (DataFusion's `PlaceholderRowExec`
            // registers none) cannot be compared; a measured child can.
            if child.actual_rows.is_some() && op.actual_rows != child.actual_rows {
                out.push(format!(
                    "[{i}] pass-through {} reports {:?} rows, its child {} {:?}",
                    op.operator, op.actual_rows, child.operator, child.actual_rows
                ));
            }
        }
    }
    if let (Some(want), Some(root)) = (root_rows, stats.last())
        && root.actual_rows != Some(want)
    {
        out.push(format!(
            "root {} reports {:?} rows, the query returned {want}",
            root.operator, root.actual_rows
        ));
    }
    if let Some(wall) = wall_ms {
        let sum: f64 = stats.iter().filter_map(|o| o.time_ms).sum();
        let bound = wall * (1.0 + TIME_SUM_EPSILON) + TIME_SUM_SLACK_MS;
        if sum > bound {
            out.push(format!(
                "operator times sum to {sum:.3} ms, above the wall time {wall:.3} ms \
                 (bound {bound:.3} ms): an operator is charged with another's work"
            ));
        }
    }
    out
}

/// Asserts some instance of `op` in `stats` reported a row count.
///
/// For the operator a proof test is about: it ran, so its rows were measured.
/// A metered operator that registered no metrics reads `None` (#363).
///
/// # Panics
///
/// Panics if no entry named `op` has `actual_rows` set.
pub fn assert_measured(stats: &[OperatorStats], op: &str, ctx: &str) {
    assert!(
        stats
            .iter()
            .any(|s| s.operator == op && s.actual_rows.is_some()),
        "{ctx}: `{op}` reported no row count; an operator that ran must say how \
         many rows it produced.\n  operators: {:#?}",
        stats.iter().map(ToString::to_string).collect::<Vec<_>>()
    );
}

/// [`stats_violations`] for a Cypher `PROFILE`: its operators, the query's
/// `result_rows` (if known) and its `total_time_ms`.
#[must_use]
pub fn metrics_violations(profile: &ProfileOutput, result_rows: Option<usize>) -> Vec<String> {
    stats_violations(
        &profile.runtime_stats,
        result_rows,
        Some(profile.total_time_ms as f64),
    )
}

/// Asserts a profile's metrics are honest; see [`stats_violations`].
///
/// # Panics
///
/// Panics listing every violation, if there is any.
pub fn assert_metrics_honest(profile: &ProfileOutput, result_rows: Option<usize>, ctx: &str) {
    let v = metrics_violations(profile, result_rows);
    assert!(
        v.is_empty(),
        "{ctx}: PROFILE metrics are not honest:\n  {}\n  operators: {:#?}",
        v.join("\n  "),
        profile
            .runtime_stats
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ops(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_string()).collect()
    }

    /// Comparison must be **exact equality, never substring**.
    ///
    /// `GraphTraverseExec` is a prefix of `GraphTraverseMainExec`, and
    /// `GraphVariableLengthTraverseExec` of
    /// `GraphVariableLengthTraverseMainExec`. A `contains`-based check — the
    /// idiom this module replaces — would report the wrong operator as present
    /// and silently vouch for a path that never ran.
    #[test]
    fn matching_is_exact_not_substring() {
        let running = ops(&["GraphTraverseMainExec"]);
        assert_uses(&running, "GraphTraverseMainExec", "ctx");
        // The prefix did NOT run, and must not be reported as having run.
        assert_avoids(&running, "GraphTraverseExec", "ctx");
    }

    fn stat(op: &str, rows: Option<usize>, ms: Option<f64>) -> OperatorStats {
        OperatorStats {
            operator: op.to_string(),
            actual_rows: rows,
            time_ms: ms,
            memory_bytes: 0,
            index_hits: None,
            index_misses: None,
        }
    }

    #[test]
    fn honest_stats_pass() {
        let stats = [
            stat("GraphScanExec", Some(10), Some(2.0)),
            stat("DeadlineGuardExec", Some(10), Some(0.01)),
            stat("ProjectionExec", Some(10), None),
        ];
        assert!(stats_violations(&stats, Some(10), Some(3.0)).is_empty());
    }

    /// Each rule trips on its own defect; these are the gate's negative control.
    #[test]
    fn each_dishonesty_is_reported() {
        let unmeasured = [stat("ReadSetRecordingExec", None, Some(1.0))];
        let r =
            std::panic::catch_unwind(|| assert_measured(&unmeasured, "ReadSetRecordingExec", "c"));
        assert!(r.is_err(), "an unmeasured operator under test must fail");
        assert_measured(&[stat("X", Some(0), None)], "X", "ran, produced nothing");

        let swallowed = [
            stat("GraphScanExec", Some(24), Some(1.0)),
            stat("ReadSetRecordingExec", Some(0), Some(0.1)),
        ];
        assert!(stats_violations(&swallowed, None, None)[0].contains("pass-through"));

        let root = [stat("GraphScanExec", Some(5), Some(1.0))];
        assert!(stats_violations(&root, Some(6), None)[0].contains("root"));

        // 107 ms of operator time against 85 ms of wall time: double counting.
        let double = [
            stat("GraphScanExec", Some(5), Some(60.0)),
            stat("OptionalFilterExec", Some(5), Some(47.0)),
        ];
        assert!(stats_violations(&double, None, Some(85.0))[0].contains("sum to"));
    }

    #[test]
    fn uses_any_accepts_one_of_several_display_names() {
        let running = ops(&["GraphScanExec", "MutationSetExec"]);
        assert_uses_any(&running, &["MutationSetExec", "MutationDeleteExec"], "ctx");
    }

    #[test]
    #[should_panic(expected = "expected the plan to use `VidLookupJoinExec`")]
    fn assert_uses_fails_when_the_operator_did_not_run() {
        assert_uses(&ops(&["HashJoinExec"]), "VidLookupJoinExec", "ctx");
    }

    #[test]
    #[should_panic(expected = "expected the plan to avoid `HashJoinExec`")]
    fn assert_avoids_fails_when_the_operator_ran() {
        assert_avoids(&ops(&["HashJoinExec"]), "HashJoinExec", "ctx");
    }
}
