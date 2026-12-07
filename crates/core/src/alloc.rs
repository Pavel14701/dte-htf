//! Counting allocator — the zero-alloc gate (`HTF_PLAN` I.3 / III.1).
//!
//! Test and bench binaries install this as their `#[global_allocator]` and
//! assert that the hot path performs **zero** allocations:
//!
//! ```ignore
//! #[global_allocator]
//! static COUNTING: dte_core::alloc::CountingAllocator = dte_core::alloc::CountingAllocator;
//!
//! CountingAllocator::begin_measure();
//! ... hot path ...
//! assert_eq!(CountingAllocator::end_measure(), 0);
//! ```
//!
//! Measurement is **per-thread**: only allocations made by the measuring
//! thread are counted. A global counter is useless under a parallel test
//! harness — sibling threads (harness setup, other tests) pollute it. The
//! thread-local flag uses `const` init so the allocator itself never
//! allocates. Global totals remain available via the snapshot API.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

static LIVE: AtomicIsize = AtomicIsize::new(0);
static TOTAL_ALLOC: AtomicUsize = AtomicUsize::new(0);
static TOTAL_FREE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static OOM: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Whether the current thread is measuring (const-init: no alloc).
    static MEASURING: Cell<bool> = const { Cell::new(false) };
    /// Allocations counted for the current measurement window.
    static MEASURED: Cell<usize> = const { Cell::new(0) };
}

/// Tracing allocator delegating to [`System`].
pub struct CountingAllocator;

impl CountingAllocator {
    /// Zero the global counters. Per-thread measurement windows are managed
    /// by [`CountingAllocator::begin_measure`]/[`end_measure`].
    pub fn reset() {
        LIVE.store(0, Ordering::Relaxed);
        TOTAL_ALLOC.store(0, Ordering::Relaxed);
        TOTAL_FREE.store(0, Ordering::Relaxed);
        PEAK.store(0, Ordering::Relaxed);
        OOM.store(0, Ordering::Relaxed);
    }

    /// Start a per-thread measurement window.
    #[inline]
    pub fn begin_measure() {
        MEASURING.with(|m| m.set(true));
        MEASURED.with(|c| c.set(0));
    }

    /// End the window; returns allocations performed by this thread inside it.
    #[inline]
    pub fn end_measure() -> usize {
        MEASURING.with(|m| m.set(false));
        MEASURED.with(|c| c.replace(0))
    }

    /// Currently live allocation count (process-wide).
    pub fn live() -> isize {
        LIVE.load(Ordering::Relaxed)
    }

    /// Total allocation calls since `reset` (process-wide).
    pub fn total_allocs() -> usize {
        TOTAL_ALLOC.load(Ordering::Relaxed)
    }

    /// Total deallocation calls since `reset` (process-wide).
    pub fn total_frees() -> usize {
        TOTAL_FREE.load(Ordering::Relaxed)
    }

    /// Maximum live allocation count since `reset`.
    pub fn peak() -> usize {
        PEAK.load(Ordering::Relaxed)
    }

    /// Failed allocation calls.
    pub fn oom_calls() -> usize {
        OOM.load(Ordering::Relaxed)
    }

    /// Snapshot helper: `(live, total_allocs)` at one instant.
    pub fn snapshot() -> (isize, usize) {
        (CountingAllocator::live(), CountingAllocator::total_allocs())
    }
}

#[inline]
fn count_if_measuring() {
    // Fast bail-out: most threads are never measuring. Both TLS cells use
    // const init and hold plain integers — `with` here never allocates.
    if MEASURING.with(Cell::get) {
        MEASURED.with(|c| c.set(c.get() + 1));
    }
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if p.is_null() {
            OOM.fetch_add(1, Ordering::Relaxed);
        } else {
            count_if_measuring();
            TOTAL_ALLOC.fetch_add(1, Ordering::Relaxed);
            let live = LIVE.fetch_add(1, Ordering::Relaxed) + 1;
            let live = live.max(0) as usize;
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(1, Ordering::Relaxed);
        TOTAL_FREE.fetch_add(1, Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() && new_size != layout.size() {
            // realloc = free + alloc semantically for counters.
            count_if_measuring();
            TOTAL_ALLOC.fetch_add(1, Ordering::Relaxed);
            TOTAL_FREE.fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            count_if_measuring();
            TOTAL_ALLOC.fetch_add(1, Ordering::Relaxed);
            let live = LIVE.fetch_add(1, Ordering::Relaxed) + 1;
            let live = live.max(0) as usize;
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }
}
