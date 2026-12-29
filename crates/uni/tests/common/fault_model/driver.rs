// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The parent side: splits a run into epochs, runs each in a child, and checks
//! every logged outcome against the model.
//!
//! # The invariant
//!
//! Checked at every `Reopen` and every `Query`:
//!
//! - the engine's state equals the model's;
//! - so an `Err` had no effect (the model never applied it);
//! - an `Ok` survived every later `Crash` (the model still holds it);
//! - a `ReadOnly` reopen sees what a `ReadWrite` one would (the model is the
//!   read-write view).
//!
//! An operation a crash interrupted (a `start` with no `end` in the log) has an
//! unknown outcome; the next check accepts the state with or without it and
//! adopts whichever the engine shows.
//!
//! # After a divergence
//!
//! The run records it, resynchronizes the model to the engine's state, and
//! continues, so one run can report several distinct defects. A failed reopen,
//! a panic, or a hang ends the run: nothing after it would mean anything.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use super::child::{ENTRY, Entry, EpochPlan};
use super::model::{State, multiset_minus};
use super::ops::{FpAction, Mode, Op, Side, WalDir, generate};
use super::registry::registry;
use crate::crash_harness::run_child_outcome;

/// Default step budget for [`replay_fault_model`].
pub const DEFAULT_STEPS: usize = 50;

/// How long one epoch's child may run before it is killed as hung.
const EPOCH_DEADLINE: Duration = Duration::from_secs(180);

/// One violation of the invariant.
#[derive(Clone, Debug)]
pub struct Divergence {
    /// Step at which the check failed.
    pub step: usize,
    /// A short signature: what kind of defect this is.
    pub class: String,
    /// The differences, or the error.
    pub detail: Vec<String>,
    /// Steps of the failed operations the divergence is attributed to.
    pub culprits: Vec<usize>,
}

/// The outcome of one run.
#[derive(Debug, Default)]
pub struct RunReport {
    /// The seed, when the run was generated from one.
    pub seed: Option<u64>,
    /// The operations run.
    pub ops: Vec<Op>,
    /// Every divergence, in order.
    pub divergences: Vec<Divergence>,
    /// Failpoints armed in some epoch.
    pub armed: BTreeSet<String>,
    /// Failpoints observed to fire: an abort callback ran, or an operation
    /// failed with the "injected" error of an armed `return`.
    pub fired: BTreeSet<String>,
    /// Steps that returned `Err`, with the error.
    pub errors: BTreeMap<usize, String>,
    /// Steps that ran to completion (with either outcome).
    pub completed: BTreeSet<usize>,
    /// Steps a crash interrupted: outcome unknown.
    pub interrupted: BTreeSet<usize>,
    /// Wall time of the run.
    pub elapsed: Duration,
    /// Number of child processes (epochs).
    pub epochs: usize,
}

impl RunReport {
    /// Whether the run held the invariant throughout.
    pub fn clean(&self) -> bool {
        self.divergences.is_empty()
    }

    /// The trace that matters for `d`: every lifecycle op, every op that
    /// failed, and the ops the divergence is attributed to, each with its
    /// outcome.
    pub fn trace_for(&self, d: &Divergence) -> String {
        let mut lines = Vec::new();
        for (i, op) in self.ops.iter().enumerate().take(d.step + 1) {
            let lifecycle = matches!(
                op,
                Op::Reopen(_) | Op::Crash | Op::Shutdown | Op::ArmFailpoint { .. }
            );
            let ran = self.completed.contains(&i) || self.interrupted.contains(&i);
            let relevant = (ran || d.culprits.contains(&i))
                && (lifecycle
                    || d.culprits.contains(&i)
                    || self.errors.contains_key(&i)
                    || i == d.step
                    || is_relevant(op, d));
            if !relevant {
                continue;
            }
            let outcome = self.outcome(i);
            let mark = if d.culprits.contains(&i) { "*" } else { " " };
            lines.push(format!("  {mark}{i:>4}  {}{outcome}", op.render()));
        }
        lines.join("\n")
    }

    /// The outcome suffix for step `i` in a trace.
    pub fn outcome(&self, i: usize) -> String {
        if let Some(e) = self.errors.get(&i) {
            format!("  -> Err({})", first_line(e))
        } else if self.interrupted.contains(&i) {
            "  -> interrupted by a crash (outcome unknown)".into()
        } else if self.completed.contains(&i) {
            String::new()
        } else {
            "  -> not run (its process had died)".into()
        }
    }

    /// Every op with its outcome, for `FAULT_MODEL_VERBOSE=1`.
    pub fn full_trace(&self) -> String {
        let mut lines = Vec::new();
        for (i, op) in self.ops.iter().enumerate() {
            lines.push(format!("   {i:>4}  {}{}", op.render(), self.outcome(i)));
        }
        lines.join("\n")
    }

    /// A full report: every divergence with its trace.
    pub fn render(&self) -> String {
        let mut s = format!(
            "fault model run (seed {:?}, {} ops, {} epochs, {:.1}s): {} divergence(s)\n",
            self.seed,
            self.ops.len(),
            self.epochs,
            self.elapsed.as_secs_f64(),
            self.divergences.len()
        );
        if std::env::var_os("FAULT_MODEL_VERBOSE").is_some() {
            s.push_str(&self.full_trace());
            s.push('\n');
        }
        for d in &self.divergences {
            s.push_str(&format!("\n[{}] at step {}\n", d.class, d.step));
            for line in &d.detail {
                s.push_str(&format!("    {line}\n"));
            }
            s.push_str("  trace (* = attributed; uninvolved data ops omitted):\n");
            s.push_str(&self.trace_for(d));
            s.push('\n');
        }
        s
    }
}

/// A data op is shown in a trace when it touches a label the divergence names.
fn is_relevant(op: &Op, d: &Divergence) -> bool {
    let label = match op {
        Op::Create { label, .. }
        | Op::Set { label, .. }
        | Op::Delete { label, .. }
        | Op::Merge { label, .. }
        | Op::Relabel { label, .. }
        | Op::CreateLabel { label, .. }
        | Op::AddProperty { label, .. }
        | Op::CreateIndex { label, .. } => label,
        Op::IoFault { op, .. } => return is_relevant(op, d),
        Op::ForkCreate { .. } | Op::Flush { .. } => return true,
        _ => return false,
    };
    d.detail
        .iter()
        .any(|l| l.contains(&format!(":{label}:")) || l.contains(&format!("\"{label}\"")))
}

fn first_line(s: &str) -> String {
    let l = s.lines().next().unwrap_or("");
    if l.len() > 160 {
        format!("{}...", &l[..160])
    } else {
        l.to_string()
    }
}

struct Run<'a> {
    ops: &'a [Op],
    /// Every state the engine may legitimately be in. One, unless an
    /// operation's outcome is unknown (a crash interrupted it, or it failed
    /// after its commit point); each such operation doubles the set, and the
    /// next check keeps only the states the engine matches.
    models: Vec<State>,
    report: RunReport,
    /// The failpoint armed with `return` in the current epoch, if any.
    return_armed: Option<String>,
    /// Step at which each label was first declared by an acknowledged op.
    declared_at: BTreeMap<String, usize>,
    /// Step at which each fork was created by an acknowledged op.
    fork_created_at: BTreeMap<String, usize>,
}

/// The error of the one seam that fails a commit already durable
/// (`commit::abandon-after-commit-point`): its outcome is unknown to the
/// caller, but the child reads the state right after it (see `epoch`).
const AMBIGUOUS_ERR: &str = super::child::AMBIGUOUS_COMMIT_ERR;

/// Most outcome-unknown operations tracked at once before the set is capped.
const MAX_MODELS: usize = 64;

impl Run<'_> {
    fn model(&self) -> &State {
        &self.models[0]
    }

    fn apply(&mut self, op: &Op) {
        for m in &mut self.models {
            m.apply(op);
        }
        self.dedup();
    }

    /// The outcome of `op` is unknown: keep both possibilities.
    fn ambiguous(&mut self, op: &Op) {
        let mut with = self.models.clone();
        for m in &mut with {
            m.apply(op);
        }
        self.models.extend(with);
        self.dedup();
        self.models.truncate(MAX_MODELS);
    }

    fn dedup(&mut self) {
        let mut seen: Vec<State> = Vec::with_capacity(self.models.len());
        for m in self.models.drain(..) {
            if !seen.contains(&m) {
                seen.push(m);
            }
        }
        self.models = seen;
    }

    fn diverge(
        &mut self,
        step: usize,
        class: impl Into<String>,
        detail: Vec<String>,
        culprits: Vec<usize>,
    ) {
        self.report.divergences.push(Divergence {
            step,
            class: class.into(),
            detail,
            culprits,
        });
    }

    /// Classifies a state divergence by what the failed operations explain.
    ///
    /// A difference is attributed to a failed operation when that operation,
    /// had it succeeded, would have produced exactly it: an extra row carrying
    /// the uid only a failed `Create`/`Merge` wrote, a missing row whose `k` a
    /// failed `Delete` targeted, a row whose `v` a failed `Set` would have
    /// written, a declaration a failed DDL would have made. What nothing
    /// explains is reported as `UNEXPLAINED`, to be root-caused by hand.
    fn classify(&self, engine: &State) -> (String, Vec<usize>) {
        let model = self.model();
        let failed: Vec<usize> = self
            .report
            .errors
            .iter()
            .filter(|(_, e)| !e.starts_with("driver:") && !e.contains(AMBIGUOUS_ERR))
            .map(|(s, _)| *s)
            .collect();
        let mut culprits = Vec::new();
        let mut classes = BTreeSet::new();
        let empty_rows = super::model::Rows::new();
        let mut sides: Vec<(String, Side, &super::model::Rows, &super::model::Rows)> = vec![(
            "primary".into(),
            Side::Primary,
            &engine.primary,
            &model.primary,
        )];
        for (name, erows) in &engine.forks {
            let Some(slot) = name.strip_prefix('f').and_then(|n| n.parse::<u8>().ok()) else {
                continue;
            };
            let mrows = model.forks.get(name).unwrap_or(&empty_rows);
            sides.push((name.clone(), Side::Fork(slot), erows, mrows));
        }
        let no_rows = Vec::new();
        for (side_name, side, erows, mrows) in sides {
            let labels: BTreeSet<&String> = erows.keys().chain(mrows.keys()).collect();
            for label in labels {
                let e = erows.get(label).unwrap_or(&no_rows);
                let m = mrows.get(label).unwrap_or(&no_rows);
                let extra = multiset_minus(e, m);
                let missing = multiset_minus(m, e);
                if extra.is_empty() && missing.is_empty() {
                    continue;
                }
                let mut explained = false;
                for &s in &failed {
                    let (how, inner) = match &self.ops[s] {
                        Op::IoFault {
                            dir: WalDir::Primary,
                            op,
                        } => ("after a primary WAL I/O fault", &**op),
                        Op::IoFault {
                            dir: WalDir::Fork(_),
                            op,
                        } => ("after a fork WAL I/O fault", &**op),
                        other => ("after an injected failure", other),
                    };
                    let verb = match inner {
                        Op::Create {
                            side: os,
                            label: l,
                            uid,
                            ..
                        } if *os == side && l == label => {
                            extra.iter().any(|r| r.0 == Some(*uid)).then_some("create")
                        }
                        Op::Merge {
                            side: os,
                            label: l,
                            uid,
                            k,
                            v,
                        } if *os == side && l == label => (extra.iter().any(|r| r.0 == Some(*uid))
                            || extra.iter().any(|r| r.1 == Some(*k) && r.2 == Some(*v)))
                        .then_some("merge"),
                        Op::Delete {
                            side: os,
                            label: l,
                            k,
                        } if *os == side && l == label => {
                            missing.iter().any(|r| r.1 == Some(*k)).then_some("delete")
                        }
                        Op::Set {
                            side: os,
                            label: l,
                            k,
                            v,
                        } if *os == side && l == label => extra
                            .iter()
                            .any(|r| r.1 == Some(*k) && r.2 == Some(*v))
                            .then_some("set"),
                        _ => None,
                    };
                    if let Some(verb) = verb {
                        explained = true;
                        culprits.push(s);
                        let where_ = if side == Side::Primary {
                            "primary"
                        } else {
                            "fork"
                        };
                        classes.insert(format!(
                            "K1 ghost write: a failed {where_} {verb} took effect on {side_name} {how}"
                        ));
                    }
                }
                // Rows whose every property reads NULL, on a label a refused
                // createLabel touched: the declaration's storage residue.
                if !explained
                    && !extra.is_empty()
                    && extra.iter().all(|r| r.0.is_none() && r.1.is_none())
                {
                    let ghost: Vec<usize> = failed
                        .iter()
                        .copied()
                        .filter(|s| {
                            matches!(&self.ops[*s], Op::CreateLabel { label: l, .. } if l == label)
                                && !self.report.errors[s].contains("already exists")
                        })
                        .collect();
                    if !ghost.is_empty() {
                        explained = true;
                        culprits.extend(ghost);
                        classes.insert(format!(
                            "K1 ghost DDL residue: after a failed CreateLabel, rows of :{label} on \
                             {side_name} read back with NULL properties"
                        ));
                    }
                }
                if !explained && side != Side::Primary && extra.is_empty() {
                    let decl = self.declared_at.get(label.as_str());
                    let made = self.fork_created_at.get(&side_name);
                    if let (Some(d), Some(c)) = (decl, made)
                        && d > c
                    {
                        culprits.extend([*c, *d]);
                        classes.insert(
                            "fork lost its rows of a label that primary declared after the fork \
                             was created (the label was schemaless at fork time)"
                                .to_string(),
                        );
                    }
                }
            }
        }
        let none = BTreeSet::new();
        for (label, eprops) in &engine.labels {
            let mprops = model.labels.get(label).unwrap_or(&none);
            if model.labels.contains_key(label) && eprops.is_subset(mprops) {
                continue;
            }
            for &s in &failed {
                match &self.ops[s] {
                    Op::CreateLabel { label: l, valid }
                        if l == label && !self.report.errors[&s].contains("already exists") =>
                    {
                        culprits.push(s);
                        classes.insert(format!(
                            "K1 ghost DDL: a failed CreateLabel ({}) left the label declared",
                            if *valid {
                                "valid config"
                            } else {
                                "invalid config"
                            }
                        ));
                    }
                    Op::AddProperty { label: l, prop } if l == label && eprops.contains(prop) => {
                        culprits.push(s);
                        classes.insert(
                            "K1 ghost DDL: a failed AddProperty left the property declared".into(),
                        );
                    }
                    _ => {}
                }
            }
        }
        culprits.sort_unstable();
        culprits.dedup();
        if classes.is_empty() {
            ("UNEXPLAINED state divergence".to_string(), culprits)
        } else {
            (
                classes.into_iter().collect::<Vec<_>>().join(" + "),
                culprits,
            )
        }
    }

    fn check(&mut self, step: usize, e: &Entry) {
        if let Some(err) = &e.dump_err {
            // Not attributed: a refused DDL on the same label looked like the
            // cause at seed 4063, and the minimized trace showed it was not.
            self.diverge(step, "state unreadable", vec![err.clone()], vec![]);
            return;
        }
        let Some(engine) = &e.dump else {
            self.diverge(
                step,
                "state unreadable",
                vec!["no dump logged".into()],
                vec![],
            );
            return;
        };
        if self.models.iter().any(|m| m == engine) {
            self.models = vec![engine.clone()];
            return;
        }
        // Report against the candidate closest to what the engine shows.
        let closest = (0..self.models.len())
            .min_by_key(|&i| self.models[i].diff(engine).len())
            .unwrap_or(0);
        self.models.swap(0, closest);
        let mut detail = self.model().diff(engine);
        let (class, culprits) = self.classify(engine);
        if let Some(Op::Reopen(Mode::ReadOnly)) = self.ops.get(step) {
            detail.insert(
                0,
                "(read-only reopen; the model is the read-write view)".into(),
            );
        }
        self.diverge(step, class, detail, culprits);
        // Resynchronize so later checks report new defects, not this one
        // again. The defect may or may not persist (an in-memory ghost can
        // vanish at the next reopen), so the correct states stay candidates.
        let mut next = vec![engine.clone()];
        next.append(&mut self.models);
        self.models = next;
        self.dedup();
        self.models.truncate(MAX_MODELS);
    }

    /// Processes one epoch's log. Returns `false` when the run cannot go on.
    fn epoch(&mut self, ops: &[(usize, Op)], dir: &Path, n: usize) -> bool {
        let plan_path = dir.join(format!("epoch-{n}.json"));
        let log_path = dir.join(format!("epoch-{n}.log"));
        let fired_path = dir.join(format!("epoch-{n}.fired"));
        let plan = EpochPlan {
            log: log_path.clone(),
            fired: fired_path.clone(),
            ops: ops.to_vec(),
        };
        std::fs::write(
            &plan_path,
            serde_json::to_vec(&plan).expect("serialize plan"),
        )
        .expect("write plan");
        let outcome = run_child_outcome(
            ENTRY,
            &plan_path.to_string_lossy(),
            &dir.join("db"),
            EPOCH_DEADLINE,
        );
        self.report.epochs += 1;
        self.return_armed = None;
        restore_wal_dirs(&dir.join("db"));
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        let entries: Vec<Entry> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("parse log line"))
            .collect();
        let started: BTreeSet<usize> = entries.iter().filter(|e| !e.end).map(|e| e.step).collect();
        let ends: BTreeMap<usize, &Entry> = entries
            .iter()
            .filter(|e| e.end)
            .map(|e| (e.step, e))
            .collect();
        if let Ok(f) = std::fs::read_to_string(&fired_path) {
            self.report.fired.extend(f.lines().map(str::to_string));
        }

        let mut interrupted = None;
        for (step, op) in ops {
            let Some(e) = ends.get(step) else {
                if started.contains(step) {
                    interrupted = Some(*step);
                }
                break;
            };
            self.report.completed.insert(*step);
            if let Some(err) = &e.err {
                self.report.errors.insert(*step, err.clone());
            }
            match op {
                Op::Reopen(_) => {
                    if let Some(err) = &e.err {
                        self.diverge(*step, "reopen failed", vec![err.clone()], vec![]);
                        return false;
                    }
                    self.check(*step, e);
                }
                Op::Query => self.check(*step, e),
                Op::Crash | Op::Shutdown => {}
                Op::ArmFailpoint { name, action, .. } => {
                    if e.err.is_none() {
                        self.report.armed.insert(name.clone());
                        if *action == FpAction::Return {
                            self.return_armed = Some(name.clone());
                        }
                    }
                }
                other => match &e.err {
                    None => {
                        match other {
                            Op::CreateLabel { label, .. } | Op::AddProperty { label, .. } => {
                                self.declared_at.entry(label.clone()).or_insert(*step);
                            }
                            Op::ForkCreate { fork } => {
                                self.fork_created_at
                                    .insert(super::ops::fork_name(*fork), *step);
                            }
                            _ => {}
                        }
                        self.apply(other);
                    }
                    Some(err) => {
                        // A refused declaration may still declare (the K1
                        // catalog ghost); remember when, for attribution.
                        if let Op::CreateLabel { label, .. } = other
                            && !err.contains("already exists")
                        {
                            self.declared_at.entry(label.clone()).or_insert(*step);
                        }
                        // This seam fails a commit that is already durable: it
                        // stands for a caller that lost the outcome, so the
                        // outcome is unknown, not "no effect".
                        //
                        // The child read the state right after it, so the
                        // candidates collapse to the one the engine shows
                        // (or the step diverges). Keeping both outcomes of
                        // every such step instead doubled the candidate set
                        // per step; past `MAX_MODELS` the truncation dropped
                        // the true state, and seed 0x6b277b9c (14 abandoned
                        // commits in one epoch) reported an UNEXPLAINED
                        // divergence the engine did not have.
                        if err.contains(AMBIGUOUS_ERR) {
                            self.ambiguous(other);
                            if e.dump.is_some() || e.dump_err.is_some() {
                                self.check(*step, e);
                            }
                        }
                        if err.contains("injected")
                            && let Some(fp) = &self.return_armed
                        {
                            self.report.fired.insert(fp.clone());
                        }
                    }
                },
            }
        }

        let last = ops.last().map(|(_, o)| o);
        if outcome.timed_out {
            self.diverge(
                interrupted.unwrap_or(ops[0].0),
                "hang: epoch exceeded its deadline",
                tail(&outcome.stderr),
                vec![],
            );
            return false;
        }
        if outcome.aborted {
            // Expected after `Crash`, or after an armed abort fired mid-op.
            if let Some(s) = interrupted {
                self.report.interrupted.insert(s);
                let op = self.ops[s].clone();
                self.ambiguous(&op);
            }
            return true;
        }
        if outcome.code == Some(0) && matches!(last, Some(Op::Shutdown)) {
            return true;
        }
        if outcome.code == Some(0) && ends.get(&ops[0].0).is_some_and(|e| e.err.is_some()) {
            return false; // reopen failed; already recorded
        }
        let step = interrupted.unwrap_or_else(|| ends.keys().last().copied().unwrap_or(ops[0].0));
        let mut detail = vec![format!(
            "child exited with {:?} (not an abort, not a clean shutdown)",
            outcome.code
        )];
        detail.extend(tail(&outcome.stderr));
        self.diverge(step, "child failed (panic?)", detail, vec![]);
        false
    }
}

/// Undoes an `IoFault` a crash interrupted.
///
/// The fault is defined to last one operation. A child that aborted inside
/// that operation (an armed abort fired) never put the WAL directory back, so
/// the parent does, before the next epoch opens the database.
fn restore_wal_dirs(db: &Path) {
    let mut candidates = vec![db.join("wal.fm_saved")];
    if let Ok(rd) = std::fs::read_dir(db.join("storage").join("wal_forks")) {
        candidates.extend(
            rd.flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "fm_saved")),
        );
    }
    for saved in candidates.into_iter().filter(|p| p.is_dir()) {
        let original = saved.with_extension("");
        if original.is_file() {
            std::fs::remove_file(&original).expect("remove the blocking file");
        }
        std::fs::rename(&saved, &original).expect("restore the WAL directory");
    }
}

fn tail(s: &str) -> Vec<String> {
    let lines: Vec<&str> = s.lines().collect();
    let from = lines.len().saturating_sub(25);
    lines[from..].iter().map(|l| (*l).to_string()).collect()
}

/// Splits `ops` into epochs: each starts at a `Reopen` and ends at the next
/// `Crash` or `Shutdown`. `None` when the structure is broken.
pub fn epochs(ops: &[Op]) -> Option<Vec<Vec<(usize, Op)>>> {
    let mut out: Vec<Vec<(usize, Op)>> = Vec::new();
    let mut cur: Option<Vec<(usize, Op)>> = None;
    for (i, op) in ops.iter().enumerate() {
        match (&mut cur, op) {
            (None, Op::Reopen(_)) => cur = Some(vec![(i, op.clone())]),
            (None, _) | (Some(_), Op::Reopen(_)) => return None,
            (Some(c), o) => {
                c.push((i, o.clone()));
                if o.ends_epoch() {
                    out.push(cur.take().expect("current epoch"));
                }
            }
        }
    }
    if cur.is_some() { None } else { Some(out) }
}

/// Runs an explicit operation list against a fresh database.
///
/// # Panics
///
/// When `ops` is not a sequence of well-formed epochs.
pub fn run_ops(ops: &[Op]) -> RunReport {
    let started = Instant::now();
    let tmp = tempfile::TempDir::new().expect("tempdir");
    let mut run = Run {
        ops,
        models: vec![State::default()],
        report: RunReport {
            ops: ops.to_vec(),
            ..RunReport::default()
        },
        return_armed: None,
        declared_at: BTreeMap::new(),
        fork_created_at: BTreeMap::new(),
    };
    for (n, ep) in epochs(ops).expect("well-formed epochs").iter().enumerate() {
        if !run.epoch(ep, tmp.path(), n) {
            break;
        }
    }
    run.report.elapsed = started.elapsed();
    run.report
}

/// Generates and runs seed `seed` with `steps` steps.
pub fn run_seed(seed: u64, steps: usize) -> RunReport {
    let mut r = run_ops(&generate(seed, steps));
    r.seed = Some(seed);
    r
}

/// Re-runs seed `seed` (at [`DEFAULT_STEPS`], or `FAULT_MODEL_STEPS`) and
/// prints its report.
///
/// The generator is a pure function of the seed and every epoch starts from
/// the on-disk state the previous one left, so a seed replays to the same
/// trace. Outcomes can differ only where the engine itself is
/// nondeterministic, which the report would then show as a changed trace.
///
/// # Panics
///
/// When the run diverges.
pub fn replay_fault_model(seed: u64) {
    let steps = std::env::var("FAULT_MODEL_STEPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_STEPS);
    let r = run_seed(seed, steps);
    println!("{}", r.render());
    assert!(r.clean(), "seed {seed:#x} diverged; report above");
}

/// Prints which registered failpoints the given runs armed and fired.
pub fn print_coverage(reports: &[&RunReport]) {
    let all = registry();
    let fired: BTreeSet<&String> = reports.iter().flat_map(|r| r.fired.iter()).collect();
    let armed: BTreeSet<&String> = reports.iter().flat_map(|r| r.armed.iter()).collect();
    println!(
        "failpoint coverage: {} of {} registered fired, {} armed",
        fired.len(),
        all.len(),
        armed.len()
    );
    for f in &all {
        let state = if fired.contains(&f.name) {
            "fired"
        } else if armed.contains(&f.name) {
            "armed, never reached"
        } else {
            "not drawn"
        };
        println!("  {:<52} {:?} {state}", f.name, f.kind);
    }
}

/// Shrinks `ops` to a smaller list that still yields a divergence whose class
/// contains `class`, by removing chunks (delta debugging, complement only).
///
/// Each candidate is a full re-run, so this is for investigation, not CI.
pub fn minimize(ops: &[Op], class: &str) -> Vec<Op> {
    let still_fails = |cand: &[Op]| -> bool {
        epochs(cand).is_some()
            && run_ops(cand)
                .divergences
                .iter()
                .any(|d| d.class.contains(class))
    };
    let mut cur = ops.to_vec();
    let mut n = 2usize;
    while cur.len() > 2 {
        let chunk = cur.len().div_ceil(n);
        let mut reduced = false;
        let mut start = 1; // never remove the first Reopen
        while start < cur.len() {
            let end = (start + chunk).min(cur.len());
            let mut cand = cur[..start].to_vec();
            cand.extend_from_slice(&cur[end..]);
            if still_fails(&cand) {
                cur = cand;
                reduced = true;
                n = (n - 1).max(2);
                break;
            }
            start = end;
        }
        if !reduced {
            if chunk <= 1 {
                break;
            }
            n = (n * 2).min(cur.len());
        }
    }
    cur
}
