// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What the optimizer tried and declined.
//!
//! Every narrow-shape rewrite in the planners (a filter over a cross join
//! planned as a hash join, a correlated subquery planned as a join, a lookup
//! join in place of a scan) used to answer "not this shape" with `Ok(None)`
//! and fall back to the general plan without a trace. A query that should
//! have been a join and ran per row looked exactly like one for which no
//! rewrite exists (class K4 of the 2026-12-19 remediation RFC).
//!
//! A rewrite now answers with [`Rewrite`]: the plan it built, or the
//! [`Decline`] that says why not. Declines go to a [`PlanDiagnostics`] sink,
//! which feeds `ExplainOutput::warnings` and the per-query
//! `rewrites_declined` counter.

use std::sync::Mutex;

/// The outcome of one optimizer rewrite attempt.
#[derive(Debug)]
pub enum Rewrite<T> {
    /// The rewrite applied and built this.
    Applied(T),
    /// The input was a candidate for the rewrite, which declined it.
    Declined(Decline),
}

impl<T> Rewrite<T> {
    /// Maps the applied value, keeping a decline as it is.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Rewrite<U> {
        match self {
            Rewrite::Applied(t) => Rewrite::Applied(f(t)),
            Rewrite::Declined(d) => Rewrite::Declined(d),
        }
    }
}

/// Why a rewrite declined, as a stable code and an optional detail.
///
/// `code` is `rewrite.reason` (for example `decorrelate.correlated_predicate`).
/// It is the label the `rewrites_declined` counter is broken down by, so it is
/// a fixed string and never carries data; `detail` is for the human reading
/// `EXPLAIN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decline {
    /// Stable `rewrite.reason` code.
    pub code: &'static str,
    /// Free-form context, for `EXPLAIN` only.
    pub detail: Option<String>,
}

impl Decline {
    /// A decline with a code and no detail.
    #[must_use]
    pub const fn new(code: &'static str) -> Self {
        Self { code, detail: None }
    }

    /// A decline with a code and a detail for `EXPLAIN`.
    #[must_use]
    pub fn with_detail(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: Some(detail.into()),
        }
    }

    /// The text `EXPLAIN` lists among its warnings.
    #[must_use]
    pub fn warning_text(&self) -> String {
        match &self.detail {
            Some(d) => format!("rewrite declined [{}]: {d}", self.code),
            None => format!("rewrite declined [{}]", self.code),
        }
    }
}

/// A collector for declines, shared by one planning pass.
#[derive(Debug, Default)]
pub struct PlanDiagnostics {
    declines: Mutex<Vec<Decline>>,
}

impl PlanDiagnostics {
    /// An empty sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one decline.
    pub fn record(&self, decline: Decline) {
        if let Ok(mut d) = self.declines.lock() {
            d.push(decline);
        }
    }

    /// Every decline recorded so far, in order.
    #[must_use]
    pub fn declines(&self) -> Vec<Decline> {
        self.declines.lock().map(|d| d.clone()).unwrap_or_default()
    }
}

/// Reports a decline to the process-wide metrics recorder.
///
/// The per-query count is kept by `QueryCounters::add_rewrite_declined`; this
/// is the aggregate across queries, labelled by the same code.
pub(crate) fn emit_global_metric(decline: &Decline) {
    metrics::counter!("uni_query_rewrites_declined_total", "reason" => decline.code).increment(1);
}
