// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Marks the threads that run Python code on behalf of a statement.
//!
//! Such a callback may call back into the database. An operation that waits
//! there for another one to end could wait for the statement that runs the
//! callback, that is, for itself. The mark lets it refuse instead: see
//! [`inside`].
//
// Rust guideline compliant

use std::cell::Cell;
use std::marker::PhantomData;

thread_local! {
    /// How many callbacks this thread is in: one may run a statement that
    /// calls another.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// The mark of one callback on this thread, taken off when dropped.
#[derive(Debug)]
#[must_use = "the mark is taken off when this is dropped"]
pub struct Callback {
    /// The mark is this thread's, so it must be dropped here.
    _this_thread: PhantomData<*const ()>,
}

/// Marks this thread as running a Python callback.
///
/// Call it wherever the engine calls a function of the user, and keep what it
/// returns until that function is back. The crate does so for every
/// plugin function.
///
/// # Examples
///
/// ```
/// use uni_plugin_pyo3::callback;
///
/// let mark = callback::enter();
/// assert!(callback::inside());
/// drop(mark);
/// assert!(!callback::inside());
/// ```
pub fn enter() -> Callback {
    DEPTH.set(DEPTH.get() + 1);
    Callback {
        _this_thread: PhantomData,
    }
}

/// Whether this thread is running a Python callback.
///
/// Work that a callback hands to another thread is not seen as part of it.
#[must_use]
pub fn inside() -> bool {
    DEPTH.get() > 0
}

impl Drop for Callback {
    fn drop(&mut self) {
        DEPTH.set(DEPTH.get() - 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_callbacks_are_counted() {
        assert!(!inside());
        let outer = enter();
        let inner = enter();
        drop(inner);
        assert!(inside());
        drop(outer);
        assert!(!inside());
    }

    #[test]
    fn the_mark_goes_when_the_callback_panics() {
        let unwound = std::panic::catch_unwind(|| {
            let _mark = enter();
            panic!("the callback failed");
        });
        assert!(unwound.is_err());
        assert!(!inside());
    }

    #[test]
    fn another_thread_is_not_marked() {
        let _mark = enter();
        assert!(!std::thread::spawn(inside).join().unwrap());
    }
}
