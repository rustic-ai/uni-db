// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Runs guest Python under its limits, and interrupts it.
//!
//! The interpreter never asks the host whether to go on, so a guest that is
//! past its time, or whose statement was cancelled, is interrupted from the
//! shared [`Watchdog`] thread: it injects `KeyboardInterrupt` into the guest's
//! thread. That is a `BaseException`, so `except Exception: pass` does not
//! swallow it, and it is injected again while the guest keeps running.
//!
//! # Caveat
//!
//! Delivery uses `PyThreadState_SetAsyncExc`, which the interpreter honors at
//! the next bytecode boundary. A guest inside a C function that does not return
//! (one long `time.sleep`, or an extension that keeps the GIL) stops only when
//! that function does, the same limitation as `KeyboardInterrupt` itself. A
//! guest that catches every `BaseException` in a loop is not stopped.
//
// Rust guideline compliant

#![cfg(feature = "pyo3")]

use std::marker::PhantomData;
use std::os::raw::c_long;
use std::sync::Arc;

use parking_lot::Mutex;
use pyo3::prelude::*;

use uni_plugin::errors::FnError;
use uni_plugin::limits::GuestCall;
use uni_plugin::watchdog::{WatchGuard, Watchdog};

static WATCHDOG: Watchdog = Watchdog::new("uni-pyo3-watchdog");

/// Rows a loop over rows handles between two looks at the limits.
///
/// The watchdog can only interrupt bytecode, and a row may run none: a guest
/// function may be a built-in. A look costs about as much as one such call.
pub(crate) const CHECK_ROWS: usize = 256;

/// Runs `f` as the guest call `guest`, attached to the interpreter.
///
/// The clock of the call starts once the interpreter is available: waiting for
/// another plugin to give it up is not this plugin's time. The thread is marked
/// as inside a [`callback`](crate::callback) meanwhile.
///
/// # Errors
///
/// The limit the call went over or the statement's interruption, before
/// whatever `f` returned; else the error of `f`.
pub(crate) fn run_guest<T>(
    guest: &mut GuestCall,
    f: impl for<'py> FnOnce(Python<'py>, &GuestCall) -> Result<T, FnError>,
) -> Result<T, FnError> {
    Python::attach(|py| {
        guest.restart_clock();
        let _callback = crate::callback::enter();
        run_attached(py, guest, |guest| f(py, guest))
    })
}

/// [`run_guest`] on a thread that is attached already.
///
/// # Errors
///
/// As [`run_guest`].
pub(crate) fn run_attached<T>(
    py: Python<'_>,
    guest: &GuestCall,
    f: impl FnOnce(&GuestCall) -> Result<T, FnError>,
) -> Result<T, FnError> {
    // The wait for the interpreter may have outlasted the statement.
    guest.check_statement()?;
    let interrupts = Interrupts::arm(py, guest)?;
    let result = f(guest);
    drop(interrupts);
    // Before the result: an interrupted guest reports whatever it makes of the
    // `KeyboardInterrupt`, or returns normally after catching it.
    guest.check()?;
    result
}

/// The interruptions of one guest call, ended when dropped.
struct Interrupts<'py> {
    thread: c_long,
    /// Read and set under the GIL, so an interruption lands before the end of
    /// the call or not at all.
    over: Arc<Mutex<bool>>,
    _watch: WatchGuard,
    /// Dropped only where it was made, attached to the interpreter.
    _attached: PhantomData<Python<'py>>,
}

impl<'py> Interrupts<'py> {
    fn arm(py: Python<'py>, guest: &GuestCall) -> Result<Self, FnError> {
        let failed = |e: &dyn std::fmt::Display| {
            FnError::new(
                FnError::CODE_GUEST_FAILED,
                format!(
                    "python plugin `{}`: could not watch the call, so it was not run: {e}",
                    guest.limits().plugin()
                ),
            )
        };
        let thread = current_thread_id(py).map_err(|e| failed(&e))?;
        let over = Arc::new(Mutex::new(false));
        let call_over = Arc::clone(&over);
        let watch = WATCHDOG
            .arm(guest.stop_check(), move || {
                // `None` when the interpreter is shutting down, and no guest
                // code runs any more.
                let _ = Python::try_attach(|_py| {
                    let over = call_over.lock();
                    if !*over {
                        // SAFETY: attached to the interpreter, which is all
                        // `SetAsyncExc` requires; `PyExc_KeyboardInterrupt` is
                        // a static of the interpreter and lives as long as it.
                        unsafe {
                            let exc = pyo3::ffi::PyExc_KeyboardInterrupt;
                            pyo3::ffi::PyThreadState_SetAsyncExc(thread, exc);
                        }
                    }
                });
            })
            .map_err(|e| failed(&e))?;
        Ok(Self {
            thread,
            over,
            _watch: watch,
            _attached: PhantomData,
        })
    }
}

impl Drop for Interrupts<'_> {
    fn drop(&mut self) {
        *self.over.lock() = true;
        // One injected as the guest returned must not surface in the next
        // Python code on this thread.
        //
        // SAFETY: attached to the interpreter, as `_attached` holds; a null
        // exception clears the pending one of the thread.
        unsafe {
            pyo3::ffi::PyThreadState_SetAsyncExc(self.thread, std::ptr::null_mut());
        }
    }
}

/// The running Python thread's id, as `PyThreadState_SetAsyncExc` takes it.
fn current_thread_id(py: Python<'_>) -> PyResult<c_long> {
    let ident: u64 = py
        .import("threading")?
        .getattr("get_ident")?
        .call0()?
        .extract()?;
    #[expect(
        clippy::cast_possible_wrap,
        reason = "SetAsyncExc takes c_long; get_ident's value round-trips against the stored thread_id"
    )]
    Ok(ident as c_long)
}
