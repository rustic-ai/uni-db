// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team
// Rust guideline compliant

//! Async calls that are done with Python before the interpreter ends.
//!
//! A call's result is handed over on a thread of the runtime. The event loop has
//! it before that thread is done with Python, so a program whose last call was
//! awaited could end meanwhile. Up to 3.13, the interpreter ends a thread that
//! asks for the GIL while it shuts down: the thread is unwound, and drops what it
//! holds of Python without the GIL. The process ended with a segmentation fault.
//!
//! [`future_into_py`] counts the threads that may be inside Python, and a hook at
//! exit waits for them.

use std::cell::OnceCell;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use pyo3_async_runtimes::generic::{self, ContextExt, Runtime};
use pyo3_async_runtimes::tokio::get_runtime;
use tokio::task::{JoinError, JoinHandle};

/// The longest an exit waits, so that a call that never returns cannot hold it.
const LONGEST_WAIT: Duration = Duration::from_secs(10);

static THREADS: Threads = Threads {
    state: Mutex::new(State {
        inside: 0,
        closed: false,
    }),
    left: Condvar::new(),
};

tokio::task_local! {
    static LOCALS: OnceCell<TaskLocals>;
}

/// The threads that may be inside Python on behalf of an async call.
struct Threads {
    state: Mutex<State>,
    left: Condvar,
}

struct State {
    inside: usize,
    /// Set at exit: no thread enters any more.
    closed: bool,
}

impl Threads {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts the calling thread in, unless the interpreter is about to end.
    fn enter(&'static self) -> Option<Inside> {
        let mut state = self.lock();
        if state.closed {
            return None;
        }
        state.inside += 1;
        Some(Inside(self))
    }

    /// Lets no thread in, and waits until those inside have left.
    fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        drop(
            self.left
                .wait_timeout_while(state, LONGEST_WAIT, |state| state.inside > 0),
        );
    }

    /// Lets threads in again, for a call that an exit handler makes after ours.
    fn open(&self) {
        self.lock().closed = false;
    }
}

/// A thread counted in; it leaves when this is dropped.
struct Inside(&'static Threads);

impl Drop for Inside {
    fn drop(&mut self) {
        self.0.lock().inside -= 1;
        self.0.left.notify_all();
    }
}

/// The tokio runtime of the bindings, with its threads counted.
struct Counted;

impl Runtime for Counted {
    type JoinError = JoinError;
    type JoinHandle = JoinHandle<()>;

    fn spawn<F>(fut: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut fut = Box::pin(fut);
        get_runtime().spawn(poll_fn(move |cx| match THREADS.enter() {
            Some(_inside) => fut.as_mut().poll(cx),
            // The process is ending: the call stops where it is.
            None => Poll::Pending,
        }))
    }

    fn spawn_blocking<F>(f: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        get_runtime().spawn_blocking(move || match THREADS.enter() {
            Some(_inside) => f(),
            // It holds Python objects, which nothing may drop any more.
            None => std::mem::forget(f),
        })
    }
}

impl ContextExt for Counted {
    fn scope<F, R>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        Box::pin(LOCALS.scope(OnceCell::from(locals), fut))
    }

    fn get_task_locals() -> Option<TaskLocals> {
        LOCALS.try_with(|cell| cell.get().cloned()).ok().flatten()
    }
}

/// Runs `fut` on the runtime and returns the awaitable of its result.
///
/// The bindings use this in place of the function of `pyo3_async_runtimes`,
/// whose threads an exit does not wait for.
///
/// # Errors
///
/// Fails when no event loop is running.
pub(crate) fn future_into_py<F, T>(py: Python<'_>, fut: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    THREADS.open();
    generic::future_into_py::<Counted, F, T>(py, fut)
}

/// Waits until no async call is inside Python.
#[pyfunction]
fn finish_async_calls(py: Python<'_>) {
    py.detach(|| THREADS.close());
}

/// Has the interpreter wait for the async calls before it ends.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    py.import("atexit")?
        .call_method1("register", (wrap_pyfunction!(finish_async_calls, module)?,))?;
    Ok(())
}
