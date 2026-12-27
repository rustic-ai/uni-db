// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The places of one plugin's concurrent calls, and the wait for one.
//!
//! A call takes a place and gives it back when it ends. When all are taken the
//! next call waits, in the order of arrival, for as long as one call may run
//! and while its statement may. What a running call needs is never held up by
//! the wait:
//!
//! - A call made inside another call of the plugin holds a place already, and
//!   the calls it would wait for may be waiting for that one. It takes a free
//!   place before those who wait, and fails at once when there is none.
//! - On a worker of a multi-threaded runtime the thread's other work moves to
//!   another thread before the wait.
//! - A single-threaded runtime stands still while its thread waits. The wait
//!   ends at once if a running call has a statement on that runtime.
//
// Rust guideline compliant

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use tokio::runtime::{Handle, RuntimeFlavor};
use uni_common::UniError;
use uni_common::open_calls::{self, Entered, OpenCall, Owner};

use super::StopCheck;

/// Time between two looks at the statement during a wait.
///
/// Nothing wakes the wait when a statement is cancelled; this is how long the
/// cancellation may go unnoticed.
const LOOK: Duration = Duration::from_millis(10);

/// Why a call got no place.
#[derive(Debug)]
pub(super) enum NoPlace {
    /// The call is inside another call of the plugin.
    Inside,
    /// A running call needs the thread that would wait.
    RuntimeNeeded,
    /// None came free in time.
    TimedOut,
    /// The statement timed out or was cancelled.
    Statement(UniError),
}

/// The places of one plugin.
#[derive(Debug)]
pub(super) struct Places {
    owner: Owner,
    limit: usize,
    queue: Mutex<Queue>,
    /// Signalled when a place comes free or the queue moves.
    moved: Condvar,
}

#[derive(Debug, Default)]
struct Queue {
    running: Vec<Arc<OpenCall>>,
    /// Tickets of the calls that wait, first come first.
    waiting: VecDeque<u64>,
    next_ticket: u64,
}

impl Places {
    pub(super) fn new(limit: u32) -> Self {
        Self {
            owner: Owner::unique(),
            limit: limit as usize,
            queue: Mutex::new(Queue::default()),
            moved: Condvar::new(),
        }
    }

    /// Takes a place, and waits for one until what `stop` makes says to stop.
    pub(super) fn take(
        self: &Arc<Self>,
        stop: impl FnOnce() -> StopCheck,
    ) -> Result<Place, NoPlace> {
        let inside = open_calls::is_inside(self.owner);
        let mut queue = self.queue.lock();
        let free = queue.running.len() < self.limit;
        if free && (inside || queue.waiting.is_empty()) {
            return Ok(self.occupy(&mut queue));
        }
        if inside {
            return Err(NoPlace::Inside);
        }
        let number = queue.next_ticket;
        queue.next_ticket += 1;
        queue.waiting.push_back(number);
        drop(queue);
        let ticket = Ticket {
            places: Arc::clone(self),
            number,
        };
        let stop = stop();
        off_the_worker(move || ticket.wait(&stop))
    }

    fn occupy(self: &Arc<Self>, queue: &mut Queue) -> Place {
        let call = OpenCall::new(self.owner);
        queue.running.push(Arc::clone(&call));
        Place {
            places: Arc::clone(self),
            call: Arc::clone(&call),
            _entered: open_calls::enter(call),
        }
    }
}

/// A call that waits, taken out of the queue when dropped.
struct Ticket {
    places: Arc<Places>,
    number: u64,
}

impl Ticket {
    fn wait(self, stop: &StopCheck) -> Result<Place, NoPlace> {
        let places = &self.places;
        let runtime = open_calls::single_threaded_runtime();
        let mut queue = places.queue.lock();
        loop {
            if queue.waiting.front() == Some(&self.number) && queue.running.len() < places.limit {
                return Ok(places.occupy(&mut queue));
            }
            if runtime.is_some_and(|id| queue.running.iter().any(|c| c.needs(id))) {
                return Err(NoPlace::RuntimeNeeded);
            }
            stop.check_statement().map_err(NoPlace::Statement)?;
            if stop.timed_out() {
                return Err(NoPlace::TimedOut);
            }
            places.moved.wait_for(&mut queue, LOOK);
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.places
            .queue
            .lock()
            .waiting
            .retain(|n| *n != self.number);
        // The next in the queue may have a place too.
        self.places.moved.notify_all();
    }
}

/// The place of one running call, given back when dropped.
#[derive(Debug)]
pub(super) struct Place {
    places: Arc<Places>,
    call: Arc<OpenCall>,
    _entered: Entered,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut queue = self.places.queue.lock();
        queue.running.retain(|c| !Arc::ptr_eq(c, &self.call));
        let awaited = !queue.waiting.is_empty();
        drop(queue);
        if awaited {
            self.places.moved.notify_all();
        }
    }
}

/// Runs `wait`, which blocks, after giving the runtime another thread for the
/// tasks of this one.
fn off_the_worker<R>(wait: impl FnOnce() -> R) -> R {
    let multi_threaded = Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == RuntimeFlavor::MultiThread);
    if !multi_threaded {
        return wait();
    }
    let mut wait = Some(wait);
    let mut run = || wait.take().map(|wait| wait());
    match catch_unwind(AssertUnwindSafe(|| tokio::task::block_in_place(&mut run))) {
        Ok(Some(result)) => result,
        Ok(None) => unreachable!("`run` is called once"),
        // Inside a `LocalSet` the runtime refuses, by a panic before it calls
        // `run`. That thread is not a worker, so it may simply block.
        Err(refused) => match run() {
            Some(result) => result,
            None => resume_unwind(refused),
        },
    }
}
