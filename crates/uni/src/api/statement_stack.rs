// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Runs a statement with the stack its plan needs and the limits it is held to.
//!
//! The statement runner plans and runs every statement in
//! [`run_statement`] (a Locy program through [`run_program`]). It
//!
//! - refuses a parameter nested past [`uni_common::MAX_VALUE_DEPTH`], before
//!   anything walks it by recursion;
//! - gives a deep statement the stack it needs: see [`uni_query::deep_stack`];
//! - installs the statement's timeout, cancellation and memory limit for
//!   planning and the expression evaluators: see
//!   [`uni_common::statement_limits`]. The runner
//!   ([`crate::api::statement`]) races the execution against the same deadline.

// Rust guideline compliant

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::Either;
use uni_common::statement_limits::{self, Interrupt, Limited, StatementLimits};
use uni_common::{Params, Result, Value};
use uni_query::deep_stack::{OnStack, bytes_for, bytes_for_statement};

use crate::api::impl_query::CancelScope;

/// Text shorter than this cannot chain enough to need extra stack.
const SHORT: usize = 256;

/// The extra stack `cypher` needs; 0 for all but very deep statements.
pub(crate) fn stack_for(cypher: &str) -> usize {
    bytes_for_statement(cypher)
}

/// [`stack_for`] a Locy program.
pub(crate) fn stack_for_locy(program: &str) -> usize {
    if program.len() < SHORT {
        0
    } else {
        bytes_for(uni_cypher::locy_statement_depth(program))
    }
}

/// The limits a statement starting now is held to.
pub(crate) fn limits(
    timeout: Duration,
    max_memory: usize,
    cancel: &CancelScope,
) -> Arc<StatementLimits> {
    limits_until(timeout, timeout, max_memory, cancel)
}

/// [`limits`] for a Locy program.
///
/// The program checks its timeout itself, between iterations and rules, and
/// then reports what it derived so far. An evaluator that failed at the same
/// moment would replace that report with a bare error, so this deadline is
/// later: it only stops what never gets back to the program's own check, such
/// as planning a rule that takes hours.
pub(crate) fn program_limits(
    timeout: Duration,
    max_memory: usize,
    cancel: &CancelScope,
) -> Arc<StatementLimits> {
    const GRACE: Duration = Duration::from_secs(1);
    let backstop = timeout.saturating_mul(2).saturating_add(GRACE);
    limits_until(backstop, timeout, max_memory, cancel)
}

/// [`limits`] for one poll of a cursor, whose statement `started` earlier.
///
/// The time its consumer takes between polls is not the statement's, so each
/// poll gets what `remaining` of its `timeout`; its clock stays the same.
pub(crate) fn poll_limits(
    started: chrono::DateTime<chrono::Utc>,
    remaining: Duration,
    timeout: Duration,
    max_memory: usize,
    cancel: &CancelScope,
) -> Arc<StatementLimits> {
    statement_limits_from(
        StatementLimits::new(max_memory, timeout).with_statement_time(started),
        remaining,
        cancel,
    )
}

/// Limits that expire after `after` and report `timeout`.
///
/// They interrupt nothing for the first moments. Planning an ordinary statement
/// takes less, and its execution then checks the deadline and the token itself:
/// a cursor opens and its stream reports the end, however short the timeout.
fn limits_until(
    after: Duration,
    timeout: Duration,
    max_memory: usize,
    cancel: &CancelScope,
) -> Arc<StatementLimits> {
    statement_limits_from(StatementLimits::new(max_memory, timeout), after, cancel)
}

/// `base`, interrupted by `cancel` or once `after` has passed from now.
fn statement_limits_from(
    base: StatementLimits,
    after: Duration,
    cancel: &CancelScope,
) -> Arc<StatementLimits> {
    const UNINTERRUPTED: Duration = Duration::from_millis(250);
    let start = Instant::now();
    let deadline = uni_common::deadline::deadline_after(start, after);
    let cancel = cancel.clone();
    Arc::new(base.with_interrupt(move || {
        if start.elapsed() < UNINTERRUPTED {
            None
        } else if cancel.is_cancelled() {
            Some(Interrupt::Cancelled)
        } else {
            (Instant::now() > deadline).then_some(Interrupt::TimedOut)
        }
    }))
}

/// `work`, polled and dropped with `bytes` of stack.
fn on_stack<F: Future>(bytes: usize, work: F) -> Either<F, OnStack<F>> {
    match bytes {
        0 => Either::Left(work),
        bytes => Either::Right(OnStack::new(work, bytes)),
    }
}

/// Runs `work`, which plans or runs `cypher`, as the module documentation says.
///
/// `work` is boxed at once: a statement's future takes hundreds of kilobytes in
/// an unoptimized build, and every `async` layer that held it by value would
/// put another copy on the caller's stack.
///
/// # Errors
///
/// `UniError::InvalidArgument` for a parameter nested too deeply, and what
/// `work` returns.
pub(crate) fn run_statement<T>(
    cypher: &str,
    params: &Params,
    limits: Arc<StatementLimits>,
    work: impl Future<Output = Result<T>>,
) -> impl Future<Output = Result<T>> {
    let checked = check_params(params.iter());
    let work = on_stack(stack_for(cypher), Box::pin(Limited::new(work, limits)));
    async move {
        checked?;
        work.await
    }
}

/// [`run_statement`] for a Locy program, with `stack` bytes of stack.
///
/// That is what its text needs ([`stack_for_locy`]) or, if more, what the
/// registered rules need that are merged into it.
///
/// # Errors
///
/// As [`run_statement`].
pub(crate) fn run_program<T>(
    stack: usize,
    params: &HashMap<String, Value>,
    limits: Arc<StatementLimits>,
    work: impl Future<Output = Result<T>>,
) -> impl Future<Output = Result<T>> {
    let checked = check_params(params);
    let work = on_stack(stack, Box::pin(Limited::new(work, limits)));
    async move {
        checked?;
        work.await
    }
}

/// Checks the parameters of the outermost statement; one it runs in turn gets
/// parameters this process computed, which their own boundary has checked.
fn check_params<'a, N: std::fmt::Display>(
    params: impl IntoIterator<Item = (N, &'a Value)>,
) -> Result<()> {
    match statement_limits::current() {
        Some(_) => Ok(()),
        None => uni_common::params::check_param_depth(params),
    }
}
