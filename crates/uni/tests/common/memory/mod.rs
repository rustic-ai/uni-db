//! What statements and databases cost in memory, measured at the allocator.
//!
//! The counters are process-wide, and nextest runs each test in its own process.
//! Under `cargo test`, which does not, [`exclusive`] keeps the tests of this
//! module apart but not the rest of the binary.

// Rust guideline compliant

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

mod fan_out;
mod open_shutdown;
mod per_row_copies;

/// Bytes allocated since the process started.
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
/// Bytes allocated and not freed.
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// The highest [`LIVE`] since [`peak_during`] last reset it.
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// The system allocator, counted.
struct Counting;

#[global_allocator]
static COUNTING: Counting = Counting;

fn grew(bytes: usize) {
    ALLOCATED.fetch_add(bytes, Relaxed);
    PEAK.fetch_max(LIVE.fetch_add(bytes, Relaxed) + bytes, Relaxed);
}

// SAFETY: every method passes its arguments to `System` unchanged and returns
// what it returned; the counters are atomics and allocate nothing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `alloc`'s contract for `layout`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `alloc_zeroed`'s contract for `layout`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller upholds `realloc`'s contract; `ptr` came from
        // `System` through this allocator.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            LIVE.fetch_sub(layout.size(), Relaxed);
            grew(new_size);
        }
        new
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        // SAFETY: as for `realloc`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// Serializes the tests of this module.
async fn exclusive() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// Bytes allocated and not freed.
fn live() -> usize {
    LIVE.load(Relaxed)
}

/// Runs `work` and returns its output with the bytes it allocated in total.
async fn allocated_during<T>(work: impl Future<Output = T>) -> (T, usize) {
    let before = ALLOCATED.load(Relaxed);
    let output = work.await;
    (output, ALLOCATED.load(Relaxed) - before)
}

/// Runs `work` and returns its output with how far live bytes rose meanwhile.
async fn peak_during<T>(work: impl Future<Output = T>) -> (T, usize) {
    let before = live();
    PEAK.store(before, Relaxed);
    let output = work.await;
    (output, PEAK.load(Relaxed).saturating_sub(before))
}
