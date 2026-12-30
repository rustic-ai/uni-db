// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The model: what the engine must hold after the operations it acknowledged.
//!
//! [`State`] is both the model and a child's dump of the engine, so the
//! invariant is plain equality. [`State::apply`] is called **only** for an
//! operation the engine returned `Ok` for: an `Err` has no effect by
//! definition, and that is the half of the contract (K1) the suite never
//! checked before.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::ops::{Op, Side, fork_name, index_name};

/// A row as `(uid, k, v)`; `None` is a NULL property.
pub type Row = (Option<i64>, Option<i64>, Option<i64>);

/// Rows per label, each list sorted. Labels with no rows are absent.
pub type Rows = BTreeMap<String, Vec<Row>>;

/// The observable state of a database.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// Rows on the primary.
    pub primary: Rows,
    /// Active forks by name, with their rows.
    pub forks: BTreeMap<String, Rows>,
    /// Declared labels among [`super::ops::LABELS`], with their declared
    /// properties among [`super::ops::PROP_UNIVERSE`].
    pub labels: BTreeMap<String, BTreeSet<String>>,
    /// Index names the driver creates (`fm_*`).
    pub indexes: BTreeSet<String>,
}

fn rows_mut(s: &mut State, side: Side) -> Option<&mut Rows> {
    match side {
        Side::Primary => Some(&mut s.primary),
        Side::Fork(f) => s.forks.get_mut(&fork_name(f)),
    }
}

fn normalize(rows: &mut Rows) {
    rows.retain(|_, v| !v.is_empty());
    for v in rows.values_mut() {
        v.sort();
    }
}

impl State {
    /// Applies an operation the engine acknowledged with `Ok`.
    ///
    /// A data operation on a fork the model does not hold is a no-op: the
    /// driver refuses it before it reaches the engine, so it cannot be `Ok`.
    pub fn apply(&mut self, op: &Op) {
        match op {
            Op::Create {
                side,
                label,
                uid,
                k,
                v,
            } => {
                if let Some(rows) = rows_mut(self, *side) {
                    rows.entry(label.clone())
                        .or_default()
                        .push((Some(*uid), Some(*k), Some(*v)));
                }
            }
            Op::Set { side, label, k, v } => {
                if let Some(rows) = rows_mut(self, *side) {
                    for r in rows.entry(label.clone()).or_default() {
                        if r.1 == Some(*k) {
                            r.2 = Some(*v);
                        }
                    }
                }
            }
            Op::Delete { side, label, k } => {
                if let Some(rows) = rows_mut(self, *side) {
                    rows.entry(label.clone())
                        .or_default()
                        .retain(|r| r.1 != Some(*k));
                }
            }
            Op::Merge {
                side,
                label,
                uid,
                k,
                v,
            } => {
                if let Some(rows) = rows_mut(self, *side) {
                    let list = rows.entry(label.clone()).or_default();
                    let mut matched = false;
                    for r in list.iter_mut() {
                        if r.1 == Some(*k) {
                            r.2 = Some(*v);
                            matched = true;
                        }
                    }
                    if !matched {
                        list.push((Some(*uid), Some(*k), Some(*v)));
                    }
                }
            }
            Op::Relabel {
                side,
                label,
                k,
                to,
                v,
            } => {
                if let Some(rows) = rows_mut(self, *side) {
                    let mut moved: Vec<Row> = Vec::new();
                    rows.entry(label.clone()).or_default().retain(|r| {
                        let stays = r.1 != Some(*k);
                        if !stays {
                            moved.push((r.0, r.1, v.or(r.2)));
                        }
                        stays
                    });
                    rows.entry(to.clone()).or_default().extend(moved);
                }
            }
            Op::CreateLabel { label, .. } => {
                // Both configurations declare the same three properties; the
                // invalid one is only expected to fail.
                let props = self.labels.entry(label.clone()).or_default();
                for p in ["k", "v", "uid"] {
                    props.insert(p.to_string());
                }
            }
            Op::AddProperty { label, prop } => {
                self.labels
                    .entry(label.clone())
                    .or_default()
                    .insert(prop.clone());
            }
            Op::CreateIndex { label, prop } => {
                self.indexes.insert(index_name(label, prop));
            }
            Op::ForkCreate { fork } => {
                let snapshot = self.primary.clone();
                self.forks.insert(fork_name(*fork), snapshot);
            }
            Op::IoFault { op, .. } => self.apply(op),
            Op::Flush { .. }
            | Op::Compact { .. }
            | Op::ArmFailpoint { .. }
            | Op::Query
            | Op::Crash
            | Op::Shutdown
            | Op::Reopen(_) => {}
        }
        normalize(&mut self.primary);
        for rows in self.forks.values_mut() {
            normalize(rows);
        }
    }

    /// Human-readable differences from `engine`, empty when equal.
    pub fn diff(&self, engine: &State) -> Vec<String> {
        let mut out = Vec::new();
        diff_rows("primary", &self.primary, &engine.primary, &mut out);
        let names: BTreeSet<&String> = self.forks.keys().chain(engine.forks.keys()).collect();
        for n in names {
            match (self.forks.get(n), engine.forks.get(n)) {
                (Some(m), Some(e)) => diff_rows(&format!("fork {n}"), m, e, &mut out),
                (Some(_), None) => {
                    out.push(format!("fork {n}: in the model, absent from the engine"))
                }
                (None, Some(_)) => {
                    out.push(format!("fork {n}: in the engine, absent from the model"))
                }
                (None, None) => {}
            }
        }
        if self.labels != engine.labels {
            out.push(format!(
                "declared labels: model {:?}, engine {:?}",
                self.labels, engine.labels
            ));
        }
        if self.indexes != engine.indexes {
            out.push(format!(
                "indexes: model {:?}, engine {:?}",
                self.indexes, engine.indexes
            ));
        }
        out
    }
}

fn diff_rows(side: &str, model: &Rows, engine: &Rows, out: &mut Vec<String>) {
    let labels: BTreeSet<&String> = model.keys().chain(engine.keys()).collect();
    let empty = Vec::new();
    for l in labels {
        let m = model.get(l).unwrap_or(&empty);
        let e = engine.get(l).unwrap_or(&empty);
        if m == e {
            continue;
        }
        let missing = multiset_minus(m, e);
        let extra = multiset_minus(e, m);
        out.push(format!(
            "{side} :{l}: missing from engine {}; extra in engine {}",
            fmt_rows(&missing),
            fmt_rows(&extra)
        ));
    }
}

/// Rows of `a` not matched one-for-one in `b`.
pub fn multiset_minus(a: &[Row], b: &[Row]) -> Vec<Row> {
    let mut rest = b.to_vec();
    let mut out = Vec::new();
    for r in a {
        if let Some(i) = rest.iter().position(|x| x == r) {
            rest.swap_remove(i);
        } else {
            out.push(*r);
        }
    }
    out
}

fn fmt_rows(rows: &[Row]) -> String {
    let f = |x: Option<i64>| x.map_or("null".to_string(), |v| v.to_string());
    let items: Vec<String> = rows
        .iter()
        .map(|(u, k, v)| format!("(uid={} k={} v={})", f(*u), f(*k), f(*v)))
        .collect();
    format!("[{}]", items.join(", "))
}
