// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Room on the stack for statements with deep plans.
//!
//! Planning, optimizing, running and dropping a plan all recurse once per plan
//! node or operator: in this crate, in DataFusion's operators (each stream polls
//! its input's) and in the compiler's own drop code. A statement of a few
//! hundred clauses overflowed an 8 MB stack, which aborts the process.
//!
//! The parser bounds how deep a statement can be, and
//! [`uni_cypher::statement_depth`] says how deep one is. [`bytes_for`] turns that
//! into stack space, and whatever plans or runs the statement does so under
//! [`run`] or [`OnStack`], which switch to a stack of that size when the current
//! one has less left. An ordinary statement needs none and pays nothing.

// Rust guideline compliant

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Stream;
use uni_cypher::StatementDepth;

/// Stack one level of a plan takes, over every phase, at most.
///
/// Measured by `deep_statements` in the integration tests, which run the
/// deepest accepted statement of each kind; an unoptimized build takes several
/// times what an optimized one does.
const BYTES_PER_PLAN_LEVEL: usize = if cfg!(debug_assertions) {
    64 << 10
} else {
    16 << 10
};

/// Stack one level of an expression tree takes, over every phase, at most.
const BYTES_PER_EXPRESSION_LEVEL: usize = if cfg!(debug_assertions) {
    32 << 10
} else {
    8 << 10
};

/// What any thread that runs statements has to spare: the smallest default
/// stack is 2 MiB.
const ALWAYS_AVAILABLE: usize = 512 << 10;

/// The stack a statement of this `depth` needs beyond what every thread has;
/// 0 if none.
#[must_use]
pub fn bytes_for(depth: StatementDepth) -> usize {
    let bytes = depth.plan * BYTES_PER_PLAN_LEVEL + depth.expression * BYTES_PER_EXPRESSION_LEVEL;
    if bytes > ALWAYS_AVAILABLE { bytes } else { 0 }
}

thread_local! {
    static NEEDED: Cell<usize> = const { Cell::new(0) };
}

/// Text shorter than this cannot chain enough to need extra stack.
const SHORT: usize = 256;

/// The stack `cypher` needs beyond what every thread has: to parse, walk, plan
/// or run it, and to drop its syntax tree. 0 for all but very deep statements.
#[must_use]
pub fn bytes_for_statement(cypher: &str) -> usize {
    if cypher.len() < SHORT {
        0
    } else {
        bytes_for(uni_cypher::statement_depth(cypher))
    }
}

/// The bytes the innermost [`run`] on this thread was given; 0 outside one.
#[must_use]
pub fn needed() -> usize {
    NEEDED.get()
}

/// Runs `f` with at least `bytes` of stack left; `0` runs it as it is.
pub fn run<R>(bytes: usize, f: impl FnOnce() -> R) -> R {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            NEEDED.set(self.0);
        }
    }

    if bytes == 0 {
        return f();
    }
    // Twice what is needed, so that a nested call finds enough and stays.
    stacker::maybe_grow(bytes, bytes * 2, || {
        let _restore = Restore(NEEDED.replace(bytes));
        f()
    })
}

/// A future or stream that is polled, and dropped, under [`run`].
#[derive(Debug)]
pub struct OnStack<T> {
    /// `None` only while dropping.
    inner: Option<Pin<Box<T>>>,
    bytes: usize,
}

impl<T> OnStack<T> {
    /// Wraps `inner`, which needs `bytes` of stack.
    pub fn new(inner: T, bytes: usize) -> Self {
        Self {
            inner: Some(Box::pin(inner)),
            bytes,
        }
    }
}

impl<T: Future> Future for OnStack<T> {
    type Output = T::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let bytes = self.bytes;
        let inner = self.inner.as_mut().expect("present until dropped");
        run(bytes, || inner.as_mut().poll(cx))
    }
}

impl<T: Stream> Stream for OnStack<T> {
    type Item = T::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let bytes = self.bytes;
        let inner = self.inner.as_mut().expect("present until dropped");
        run(bytes, || inner.as_mut().poll_next(cx))
    }
}

impl<T> Drop for OnStack<T> {
    fn drop(&mut self) {
        let inner = self.inner.take();
        run(self.bytes, || drop(inner));
    }
}

/// A value that recurses when dropped, such as a deep plan kept for later.
#[derive(Debug)]
pub struct DropOnStack<T> {
    /// `None` only while dropping.
    value: Option<T>,
    bytes: usize,
}

impl<T> DropOnStack<T> {
    /// Wraps `value`, whose drop needs at most `bytes` of stack.
    pub fn new(value: T, bytes: usize) -> Self {
        Self {
            value: Some(value),
            bytes,
        }
    }
}

impl<T> std::ops::Deref for DropOnStack<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value.as_ref().expect("present until dropped")
    }
}

impl<T> std::ops::DerefMut for DropOnStack<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value.as_mut().expect("present until dropped")
    }
}

impl<T> Drop for DropOnStack<T> {
    fn drop(&mut self) {
        let value = self.value.take();
        run(self.bytes, || drop(value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recurse(depth: usize) -> usize {
        let frame = std::hint::black_box([depth; 32]);
        if depth == 0 {
            frame[0]
        } else {
            recurse(depth - 1) + frame[1] / depth
        }
    }

    #[test]
    fn a_small_thread_can_run_poll_and_drop_deep_work() {
        const BYTES: usize = 64 << 20;
        struct Deep;
        impl Drop for Deep {
            fn drop(&mut self) {
                assert_eq!(recurse(50_000), 50_000);
                assert_eq!(needed(), BYTES);
            }
        }
        std::thread::Builder::new()
            .stack_size(256 << 10)
            .spawn(|| {
                assert_eq!(run(BYTES, || recurse(50_000)), 50_000);
                assert_eq!(needed(), 0);
                let deep = Deep;
                let polled = OnStack::new(
                    async move {
                        let _deep = deep;
                        recurse(50_000)
                    },
                    BYTES,
                );
                assert_eq!(futures::executor::block_on(polled), 50_000);
                drop(OnStack::new(Deep, BYTES));
                drop(DropOnStack::new(Deep, BYTES));
            })
            .expect("spawn")
            .join()
            .expect("no overflow");
    }

    #[test]
    fn ordinary_statements_need_no_extra_stack() {
        let depth = |text: &str| bytes_for(uni_cypher::statement_depth(text));
        assert_eq!(
            depth("MATCH (n:A)-[:R]->(m) WHERE n.k = 1 AND m.k > 2 RETURN n, m"),
            0
        );
        assert!(depth(&"WITH 1 AS x ".repeat(200)) > 0);
    }
}
