// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A thread that stops guest code which cannot be asked to stop itself.
//!
//! A Rhai engine and a WebAssembly store call back into the host while they
//! run, and look at their limits there. A Python interpreter and an Extism
//! plugin do not: they have to be interrupted from another thread. A loader
//! for such a runtime owns one static [`Watchdog`] and arms it around each
//! call.
//!
//! One thread serves every call of a runtime. It is started by the first call,
//! ticks while calls are armed and sleeps when there are none, so arming costs
//! a lock and no thread.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::limits::StopCheck;

/// How often armed calls are looked at. A call may run this much past its
/// deadline; small against any useful limit, and 40 wake-ups a second cost
/// nothing that can be measured.
const TICK: Duration = Duration::from_millis(25);

/// How long to wait before stopping the same call again.
///
/// One interruption may be lost: a guest can catch it, and one delivered
/// between two phases of a call is dropped by some runtimes.
const REPEAT: Duration = Duration::from_millis(500);

/// Ticks without an armed call before the thread sleeps until the next one.
/// About a second, so that a query calling a plugin once per batch does not
/// wake the thread each time.
const IDLE_TICKS: u32 = 40;

type Stop = Arc<dyn Fn() + Send + Sync>;

struct Armed {
    check: StopCheck,
    stop: Stop,
    /// Set once stopped: when to do it again.
    again_at: Option<Instant>,
}

struct State {
    next_id: u64,
    armed: BTreeMap<u64, Armed>,
    started: bool,
    asleep: bool,
}

/// Interrupts calls that are past their limits; see the
/// [module documentation](self).
pub struct Watchdog {
    thread_name: &'static str,
    state: Mutex<State>,
    wake: Condvar,
}

impl std::fmt::Debug for Watchdog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watchdog")
            .field("thread_name", &self.thread_name)
            .field("armed", &self.state.lock().armed.len())
            .finish_non_exhaustive()
    }
}

impl Watchdog {
    /// A watchdog whose thread, once needed, is called `thread_name`.
    #[must_use]
    pub const fn new(thread_name: &'static str) -> Self {
        Self {
            thread_name,
            state: Mutex::new(State {
                next_id: 0,
                armed: BTreeMap::new(),
                started: false,
                asleep: false,
            }),
            wake: Condvar::new(),
        }
    }

    /// Runs `stop` on the watchdog's thread once `check` says the call must
    /// stop, and again twice a second until the returned guard is dropped.
    ///
    /// `stop` may still be running, or about to run, when the guard has been
    /// dropped: it must find out for itself that the call is over. It may take
    /// locks, but while it waits no other call is watched.
    ///
    /// # Errors
    ///
    /// The error of starting the thread. The call must then not run: nothing
    /// would stop it.
    pub fn arm(
        &'static self,
        check: StopCheck,
        stop: impl Fn() + Send + Sync + 'static,
    ) -> std::io::Result<WatchGuard> {
        let mut state = self.state.lock();
        if !state.started {
            std::thread::Builder::new()
                .name(self.thread_name.to_owned())
                .spawn(move || self.run())?;
            state.started = true;
        }
        let id = state.next_id;
        state.next_id += 1;
        state.armed.insert(
            id,
            Armed {
                check,
                stop: Arc::new(stop),
                again_at: None,
            },
        );
        if state.asleep {
            state.asleep = false;
            self.wake.notify_one();
        }
        Ok(WatchGuard { dog: self, id })
    }

    fn run(&self) {
        let mut idle = 0;
        let mut state = self.state.lock();
        loop {
            if state.armed.is_empty() {
                idle += 1;
                if idle > IDLE_TICKS {
                    state.asleep = true;
                    while state.asleep {
                        self.wake.wait(&mut state);
                    }
                    idle = 0;
                }
            } else {
                idle = 0;
                let due = state.due(Instant::now());
                if !due.is_empty() {
                    MutexGuard::unlocked(&mut state, || {
                        for stop in due {
                            // The thread serves every other call as well, so
                            // one failure must not end it.
                            if catch_unwind(AssertUnwindSafe(|| stop())).is_err() {
                                tracing::error!("interrupting a guest plugin call panicked");
                            }
                        }
                    });
                }
            }
            MutexGuard::unlocked(&mut state, || std::thread::sleep(TICK));
        }
    }
}

impl State {
    /// The calls to stop now.
    fn due(&mut self, now: Instant) -> Vec<Stop> {
        self.armed
            .values_mut()
            .filter(|a| a.again_at.is_none_or(|t| now >= t) && a.check.must_stop())
            .map(|a| {
                a.again_at = Some(now + REPEAT);
                Arc::clone(&a.stop)
            })
            .collect()
    }
}

/// Watches one call until dropped.
#[derive(Debug)]
pub struct WatchGuard {
    dog: &'static Watchdog,
    id: u64,
}

impl Drop for WatchGuard {
    fn drop(&mut self) {
        self.dog.state.lock().armed.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::{GuestLimits, GuestRuntime};
    use crate::{Capability, CapabilitySet};
    use std::sync::mpsc;
    use uni_common::PluginLimits;

    static DOG: Watchdog = Watchdog::new("uni-test-watchdog");

    fn check(ms: u64) -> StopCheck {
        let grants = CapabilitySet::from_iter_of([Capability::WallClockMillisPerCall(ms)]);
        GuestLimits::resolve(
            GuestRuntime::Python,
            "ai.test",
            &grants,
            &PluginLimits::default(),
            &CapabilitySet::new(),
        )
        .unwrap()
        .begin()
        .unwrap()
        .stop_check()
    }

    /// Generous: the assertion is that it happens at all, on any machine.
    const SOON: Duration = Duration::from_secs(20);

    #[test]
    fn only_the_call_past_its_deadline_is_stopped_and_repeatedly() {
        let (tx, rx) = mpsc::channel();
        let slow_tx = tx.clone();
        let _slow = DOG
            .arm(check(600_000), move || {
                let _ = slow_tx.send("slow");
            })
            .unwrap();
        let quick = DOG
            .arm(check(1), move || {
                let _ = tx.send("quick");
            })
            .unwrap();
        assert_eq!(rx.recv_timeout(SOON), Ok("quick"));
        assert_eq!(rx.recv_timeout(SOON), Ok("quick"));
        drop(quick);
    }

    #[test]
    fn a_panicking_stop_does_not_end_the_watch() {
        let _bad = DOG.arm(check(1), || panic!("cannot stop")).unwrap();
        let (tx, rx) = mpsc::channel();
        let _good = DOG
            .arm(check(50), move || {
                let _ = tx.send(());
            })
            .unwrap();
        assert_eq!(rx.recv_timeout(SOON), Ok(()));
    }
}
