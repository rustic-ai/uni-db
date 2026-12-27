// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which calls into guest plugins the running code is inside of.
//!
//! A plugin may allow only so many calls at once, and a call over that number
//! waits for another to end. That is safe unless the one it waits for is
//! waiting too: a guest whose host function runs a statement that calls the
//! same plugin holds a place while the inner call asks for one. So a call has
//! to know what it is inside of, on whatever thread it is made:
//!
//! - on the thread of the outer call, from the thread ([`enter`]);
//! - on another thread, from the statement the outer call started:
//!   [`StatementLimits::new`](crate::statement_limits::StatementLimits::new)
//!   notes the calls it is made under, and the limits go wherever the statement
//!   runs.
//!
//! A guest that starts a thread of its own and runs a statement there is not
//! seen as the outer call.

// Rust guideline compliant

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::runtime::{Handle, Id, RuntimeFlavor};

use crate::statement_limits;

/// The plugin, as loaded once, that a call belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner(u64);

impl Owner {
    /// An owner unlike every other of this process.
    #[must_use]
    pub fn unique() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// One call into a guest that has not ended.
#[derive(Debug)]
pub struct OpenCall {
    owner: Owner,
    /// The single-threaded runtimes that the statements running inside the
    /// call need, one entry for each statement.
    runtimes: Mutex<Vec<Id>>,
}

impl OpenCall {
    /// A call of `owner`.
    #[must_use]
    pub fn new(owner: Owner) -> Arc<Self> {
        Arc::new(Self {
            owner,
            runtimes: Mutex::new(Vec::new()),
        })
    }

    /// Whether a statement inside the call needs the thread of the
    /// single-threaded runtime `id`.
    #[must_use]
    pub fn needs(&self, id: Id) -> bool {
        self.lock().contains(&id)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Id>> {
        // Each change is one push or one removal, so there is no half of one.
        self.runtimes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

thread_local! {
    static ENTERED: RefCell<Vec<Arc<OpenCall>>> = const { RefCell::new(Vec::new()) };
}

/// Holds a call as one the current thread is inside of, until it is dropped.
#[derive(Debug)]
#[must_use = "the thread is inside the call for as long as this value lives"]
pub struct Entered {
    call: Arc<OpenCall>,
    /// Dropped only on the thread that made it.
    _thread: PhantomData<*const ()>,
}

/// Makes the current thread run inside `call`.
pub fn enter(call: Arc<OpenCall>) -> Entered {
    ENTERED.with_borrow_mut(|calls| calls.push(Arc::clone(&call)));
    Entered {
        call,
        _thread: PhantomData,
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        // By identity: two calls of a thread need not end in reverse order.
        ENTERED.with_borrow_mut(|calls| {
            if let Some(at) = calls.iter().rposition(|c| Arc::ptr_eq(c, &self.call)) {
                calls.remove(at);
            }
        });
    }
}

/// Whether the running code is inside a call of `owner`.
///
/// # Examples
///
/// ```
/// use uni_common::open_calls::{OpenCall, Owner, enter, is_inside};
///
/// let owner = Owner::unique();
/// let entered = enter(OpenCall::new(owner));
/// assert!(is_inside(owner) && !is_inside(Owner::unique()));
/// drop(entered);
/// assert!(!is_inside(owner));
/// ```
#[must_use]
pub fn is_inside(owner: Owner) -> bool {
    ENTERED.with_borrow(|calls| calls.iter().any(|c| c.owner == owner))
        || statement_limits::current()
            .and_then(|limits| limits.started_in().map(|s| s.is_inside(owner)))
            .unwrap_or(false)
}

/// The calls a statement was started in, and its need of a runtime's thread.
#[derive(Debug)]
pub(crate) struct StartedIn {
    calls: Vec<Arc<OpenCall>>,
    /// The single-threaded runtime the statement was started on.
    runtime: Option<Id>,
}

impl StartedIn {
    /// Notes the calls the running code is inside of; `None` outside of any.
    pub(crate) fn here() -> Option<Self> {
        let mut calls = ENTERED.with_borrow(Vec::clone);
        if let Some(outer) = statement_limits::current()
            && let Some(outer) = outer.started_in()
        {
            for call in &outer.calls {
                if !calls.iter().any(|c| Arc::ptr_eq(c, call)) {
                    calls.push(Arc::clone(call));
                }
            }
        }
        if calls.is_empty() {
            return None;
        }
        let runtime = single_threaded_runtime();
        if let Some(id) = runtime {
            for call in &calls {
                call.lock().push(id);
            }
        }
        Some(Self { calls, runtime })
    }

    fn is_inside(&self, owner: Owner) -> bool {
        self.calls.iter().any(|c| c.owner == owner)
    }
}

impl Drop for StartedIn {
    fn drop(&mut self) {
        let Some(id) = self.runtime else { return };
        for call in &self.calls {
            let mut runtimes = call.lock();
            if let Some(at) = runtimes.iter().position(|r| *r == id) {
                runtimes.swap_remove(at);
            }
        }
    }
}

/// The runtime of the current thread if all its tasks share one thread.
///
/// Such a runtime makes no progress while its thread is blocked.
#[must_use]
pub fn single_threaded_runtime() -> Option<Id> {
    Handle::try_current()
        .ok()
        .filter(|handle| handle.runtime_flavor() == RuntimeFlavor::CurrentThread)
        .map(|handle| handle.id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statement_limits::StatementLimits;
    use std::time::Duration;

    #[test]
    fn calls_of_a_thread_end_in_any_order() {
        let (first, second) = (Owner::unique(), Owner::unique());
        let outer = enter(OpenCall::new(first));
        let inner = enter(OpenCall::new(second));
        drop(outer);
        assert!(!is_inside(first));
        assert!(is_inside(second));
        drop(inner);
        assert!(ENTERED.with_borrow(Vec::is_empty));
    }

    #[test]
    fn a_statement_takes_the_calls_it_was_started_in_to_other_threads() {
        let owner = Owner::unique();
        let entered = enter(OpenCall::new(owner));
        let inner = Arc::new(StatementLimits::new(0, Duration::ZERO));
        // Started in the inner one, which was started in the call.
        let innermost = std::thread::scope(|threads| {
            let start = || inner.enter(|| Arc::new(StatementLimits::new(0, Duration::ZERO)));
            threads.spawn(start).join().unwrap()
        });
        drop(entered);
        let outside = Arc::new(StatementLimits::new(0, Duration::ZERO));
        let seen = |limits: &Arc<StatementLimits>| {
            std::thread::scope(|threads| {
                let ask = || limits.enter(|| is_inside(owner));
                threads.spawn(ask).join().unwrap()
            })
        };
        assert!(seen(&inner));
        assert!(seen(&innermost));
        assert!(!seen(&outside));
        assert!(!is_inside(owner));
    }

    #[test]
    fn a_call_needs_the_runtime_of_its_statement_while_that_runs() {
        let single = || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
        };
        let (runtime, other) = (single(), single());
        let call = OpenCall::new(Owner::unique());
        let _entered = enter(Arc::clone(&call));
        let statement = {
            let _on = runtime.enter();
            StatementLimits::new(0, Duration::ZERO)
        };
        let copy = statement.clone();
        drop(statement);
        assert!(call.needs(runtime.handle().id()));
        assert!(!call.needs(other.handle().id()));
        drop(copy);
        assert!(!call.needs(runtime.handle().id()));
    }
}
