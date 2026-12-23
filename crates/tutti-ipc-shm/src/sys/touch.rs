//! Faults in a mapping's pages by touching each, for a system whose mapping call cannot.

#![allow(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};

/// No supported system has a smaller page, so this reaches every page.
const STEP: usize = 4096;

/// Faults in every page of the `len` bytes at `ptr`, the page-aligned base of a mapping, for
/// writing, and changes none of its bytes.
pub(crate) fn fault_in(ptr: *mut u8, len: usize) {
    for offset in (0..len / 8 * 8).step_by(STEP) {
        // SAFETY: `offset + 8 <= len`, so the word is inside the mapping the caller has just made, and
        // `offset` is a multiple of 8 from a page-aligned base. The access is atomic.
        //
        // Adding zero is a write, so the page is made writable, and it is one atomic step, so a
        // store the peer makes to the word at the same time is not lost, as it would be by a load
        // and a store. `Relaxed`: no other memory depends on it.
        unsafe { AtomicU64::from_ptr(ptr.add(offset).cast()).fetch_add(0, Ordering::Relaxed) };
    }
}
