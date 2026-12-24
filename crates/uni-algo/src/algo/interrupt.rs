// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Ending a running algorithm when its statement has to stop.
//!
//! [`Algorithm::run`](crate::algo::algorithms::Algorithm::run) has no error to
//! return, and an iteration count from an argument, or a search over paths,
//! can keep it busy for as long as anyone likes. So the loops call
//! [`checkpoint`], which unwinds to [`run`]; the unwinding carries the
//! statement's own error and is not a panic (no hook runs, nothing prints).

// Rust guideline compliant

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use uni_common::UniError;
use uni_common::statement_limits::{self, StatementLimits};

/// The error [`checkpoint`] unwinds with.
struct Interrupted(UniError);

/// Runs an algorithm that calls [`checkpoint`].
///
/// # Errors
///
/// Why the statement had to stop: its deadline, a cancellation or its memory
/// limit.
pub fn run<R>(algorithm: impl FnOnce() -> R) -> Result<R, UniError> {
    // The algorithm's state is dropped by the unwinding; only its shared,
    // read-only projection is seen again.
    catch_unwind(AssertUnwindSafe(algorithm)).map_err(|payload| {
        match payload.downcast::<Interrupted>() {
            Ok(interrupted) => interrupted.0,
            Err(panic) => resume_unwind(panic),
        }
    })
}

fn stop(e: UniError) -> ! {
    resume_unwind(Box::new(Interrupted(e)))
}

/// Ends the algorithm here if its statement has to stop. Called under [`run`].
pub(crate) fn checkpoint() {
    statement_limits::check().unwrap_or_else(|e| stop(e));
}

/// Bytes an algorithm's threads have produced together.
pub(crate) struct Produced {
    limits: Option<Arc<StatementLimits>>,
    bytes: AtomicUsize,
}

impl Produced {
    /// Nothing yet, for the statement the calling thread runs.
    pub(crate) fn new() -> Self {
        Self {
            limits: statement_limits::current(),
            bytes: AtomicUsize::new(0),
        }
    }

    /// Adds `bytes`, and ends the algorithm if they are too many or its
    /// statement has to stop. Any thread may call this.
    pub(crate) fn add(&self, bytes: usize) {
        let total = self
            .bytes
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        let within = || statement_limits::reserve(total).and_then(|()| statement_limits::check());
        match &self.limits {
            Some(limits) => limits.enter(within),
            None => within(),
        }
        .unwrap_or_else(|e| stop(e));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::algo::algorithms::{
        Algorithm, AllSimplePaths, AllSimplePathsConfig, PageRank, PageRankConfig, RandomWalk,
        RandomWalkConfig,
    };
    use crate::algo::test_utils::build_test_graph;
    use uni_common::core::id::Vid;

    fn cycle() -> crate::algo::GraphProjection {
        let vids = (0..3).map(Vid::new).collect();
        build_test_graph(
            vids,
            vec![
                (Vid::new(0), Vid::new(1)),
                (Vid::new(1), Vid::new(2)),
                (Vid::new(2), Vid::new(0)),
            ],
        )
    }

    fn within<R>(limits: StatementLimits, f: impl FnOnce() -> R) -> Result<R, UniError> {
        Arc::new(limits).enter(|| run(f))
    }

    #[test]
    fn an_iteration_count_does_not_outlive_the_statement() {
        let started = std::time::Instant::now();
        let limits = StatementLimits::new(0, Duration::from_millis(50)).with_interrupt(move || {
            (started.elapsed() > Duration::from_millis(50))
                .then_some(statement_limits::Interrupt::TimedOut)
        });
        let config = PageRankConfig {
            max_iterations: usize::MAX,
            tolerance: 0.0,
            ..Default::default()
        };
        let got = within(limits, || PageRank::run(&cycle(), config));
        assert!(got.is_err());
    }

    #[test]
    fn a_walk_length_is_charged_as_it_is_walked() {
        let config = |walk_length| RandomWalkConfig {
            walk_length,
            walks_per_node: 1,
            ..Default::default()
        };
        let limits = || StatementLimits::new(1 << 20, Duration::from_secs(30));
        let got = within(limits(), || {
            RandomWalk::run(&cycle(), config(usize::MAX - 1))
        });
        assert!(
            matches!(got, Err(UniError::MemoryLimitExceeded { .. })),
            "expected the memory limit"
        );
        let walks = within(limits(), || RandomWalk::run(&cycle(), config(10)))
            .expect("within the limit")
            .expect("no negative weight");
        assert_eq!(walks.walks.len(), 3);
    }

    #[test]
    fn a_path_length_is_no_allocation() {
        let config = AllSimplePathsConfig {
            source: Vid::new(0),
            target: Vid::new(2),
            min_depth: 0,
            max_depth: usize::MAX,
            limit: 10,
        };
        assert_eq!(AllSimplePaths::run(&cycle(), config).paths.len(), 1);
    }

    #[test]
    #[should_panic(expected = "a real one")]
    fn a_panic_stays_a_panic() {
        let _ = run(|| panic!("a real one"));
    }
}
