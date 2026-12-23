//! macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
//! with the SHARED flag, called directly (they exist from macOS 14.4; there is no lookup at run
//! time and no fallback).
#![allow(unsafe_code)]

use std::io;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use tutti_ipc_shm::{Handle, OwnedHandle, Share};

use crate::protocol::Park;

/// What this OS needs besides the word: nothing.
#[derive(Debug)]
pub(crate) struct Os;

impl Os {
    pub(crate) fn create() -> io::Result<Os> {
        Ok(Os)
    }

    pub(crate) fn waiting(self) -> Os {
        self
    }

    pub(crate) fn open(_handle: Option<Handle>) -> io::Result<Os> {
        Ok(Os)
    }

    pub(crate) fn open_owned(_handle: Option<OwnedHandle>) -> io::Result<Os> {
        Ok(Os)
    }

    pub(crate) fn share(&self) -> io::Result<Option<Share>> {
        Ok(None)
    }

    pub(crate) fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        Ok(None)
    }

    pub(crate) fn try_clone(&self) -> io::Result<Os> {
        Ok(Os)
    }
}

impl Park for Os {
    fn park(&self, word: &AtomicU32, expected: u32, timeout: Duration) {
        // The timeout is relative and must not be zero (that is `EINVAL`).
        let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX).max(1);
        // SAFETY: `word` is a live, 4-byte aligned `AtomicU32`; the call reads it atomically and
        // sleeps while it equals `expected`. The SHARED flag keys the wait on the physical page,
        // as a wake from another process needs. Every error (`ETIMEDOUT`, `EINTR`, a changed
        // value) means "look at the word again", so the result is not used.
        unsafe {
            libc::os_sync_wait_on_address_with_timeout(
                word.as_ptr().cast(),
                u64::from(expected),
                size_of::<AtomicU32>(),
                libc::OS_SYNC_WAIT_ON_ADDRESS_SHARED,
                libc::OS_CLOCK_MACH_ABSOLUTE_TIME,
                nanos,
            );
        }
    }

    fn unpark(&self, word: &AtomicU32) {
        // SAFETY: as for `park`: a live, aligned word, the same size and the SHARED flag the
        // sleeper used (a wake must match its wait). "No waiter" is an error that is ignored.
        unsafe {
            libc::os_sync_wake_by_address_any(
                word.as_ptr().cast(),
                size_of::<AtomicU32>(),
                libc::OS_SYNC_WAKE_BY_ADDRESS_SHARED,
            );
        }
    }
}
