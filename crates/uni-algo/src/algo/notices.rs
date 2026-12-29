// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What an algorithm has to say about its answer besides the answer.
//!
//! A search that a bound cut short, or a measure still changing when its rounds
//! were used up, gives fewer or other rows than a complete run. The rows don't
//! show it. So the algorithm calls `notice`, and whoever started it collects
//! the texts in a [`Notices`] and passes them on as warnings of the statement.
//!
//! [`Algorithm::Result`](crate::algo::algorithms::Algorithm::Result) can't carry
//! them: the result types are public, with public fields.

// Rust guideline compliant

use std::cell::RefCell;
use std::sync::{Arc, Mutex, PoisonError};

thread_local! {
    /// Where the algorithm on this thread puts its notices.
    static CURRENT: RefCell<Option<Notices>> = const { RefCell::new(None) };
}

/// The notices of one or more runs, in the order they were given. A clone
/// shares them.
#[derive(Clone, Debug, Default)]
pub struct Notices(Arc<Mutex<Vec<String>>>);

impl Notices {
    /// Adds `text`, unless it is there already.
    pub fn add(&self, text: String) {
        let mut texts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !texts.contains(&text) {
            texts.push(text);
        }
    }

    /// Takes all notices out.
    #[must_use]
    pub fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Runs `algorithm`, whose notices go here.
    pub(crate) fn collect<R>(&self, algorithm: impl FnOnce() -> R) -> R {
        /// Puts the outer collector back, also when the algorithm unwinds.
        struct Outer(Option<Notices>);
        impl Drop for Outer {
            fn drop(&mut self) {
                let outer = self.0.take();
                CURRENT.with_borrow_mut(|current| *current = outer);
            }
        }
        let _outer = Outer(CURRENT.replace(Some(self.clone())));
        algorithm()
    }
}

/// Tells whoever started the algorithm on this thread `text`; nobody, if it was
/// started without a collector.
///
/// Call it from the thread that runs the algorithm, not from a parallel part.
pub(crate) fn notice(text: impl FnOnce() -> String) {
    CURRENT.with_borrow(|current| {
        if let Some(notices) = current {
            notices.add(text());
        }
    });
}

/// Tells that an iterative measure used up its rounds and was still changing.
///
/// `tolerance` is the change it was to end at. With zero or less it can never
/// end, so the rounds are what the caller asked for and there is nothing to
/// tell.
pub(crate) fn unsettled(rounds: usize, tolerance: f64) {
    if tolerance > 0.0 {
        notice(|| {
            format!(
                "the result was still changing after {rounds} rounds and is an approximation; \
                 raise maxIterations for more rounds"
            )
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_notice_goes_to_the_nearest_collector_and_back_after_a_panic() {
        notice(|| unreachable!("nobody asked for it"));
        let (outer, inner) = (Notices::default(), Notices::default());
        outer.collect(|| {
            notice(|| "first".to_owned());
            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.collect::<()>(|| {
                    notice(|| "second".to_owned());
                    std::panic::resume_unwind(Box::new(()));
                })
            }));
            assert!(unwound.is_err());
            notice(|| "third".to_owned());
            notice(|| "first".to_owned());
        });
        assert_eq!(outer.take(), ["first", "third"]);
        assert_eq!(inner.take(), ["second"]);
        assert!(outer.take().is_empty());
    }
}
