//! Per-isolate accounting for V8 backing stores outside the JavaScript heap.
//! No allocator callback may enter V8, panic or require a Tokio executor.
use std::ffi::c_void;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use deno_core::v8;

const LIMIT: usize = 64 * crate::MIB;

#[derive(Default)]
pub(super) struct Budget {
    used: AtomicUsize,
    exceeded: AtomicBool,
}

impl Budget {
    pub fn exceeded(&self) -> bool {
        self.exceeded.load(Ordering::Acquire)
    }

    pub fn allocator(self: &Arc<Self>) -> v8::UniqueRef<v8::Allocator> {
        static CALLBACKS: v8::RustAllocatorVtable<Budget> = v8::RustAllocatorVtable {
            allocate,
            allocate_uninitialized: allocate,
            free,
            drop: release,
            max_allocation_size: None,
        };
        // SAFETY: the static vtable is typed for Budget. V8 owns one strong
        // reference for the allocator's lifetime, released once in release.
        unsafe { v8::new_rust_allocator(Arc::into_raw(self.clone()), &CALLBACKS) }
    }
}

unsafe extern "C" fn allocate(budget: &Budget, len: usize) -> *mut c_void {
    if budget
        .used
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            used.checked_add(len).filter(|total| *total <= LIMIT)
        })
        .is_err()
    {
        budget.exceeded.store(true, Ordering::Release);
        return ptr::null_mut();
    }
    // SAFETY: libc returns zeroed, aligned storage or null. Use the same
    // path for uninitialized requests so no previous data can be observed.
    let data = unsafe { libc::calloc(1, len.max(1)) };
    if data.is_null() {
        budget.used.fetch_sub(len, Ordering::Relaxed);
        budget.exceeded.store(true, Ordering::Release);
    }
    data
}

unsafe extern "C" fn free(budget: &Budget, data: *mut c_void, len: usize) {
    if !data.is_null() {
        // SAFETY: the V8 allocator contract pairs each successful allocation
        // with one Free of the same pointer and length, possibly on another thread.
        unsafe { libc::free(data) };
        budget.used.fetch_sub(len, Ordering::Relaxed);
    }
}

unsafe extern "C" fn release(handle: *const Budget) {
    // SAFETY: this is the unique matching drop for Arc::into_raw above.
    unsafe { drop(Arc::from_raw(handle)) };
}
