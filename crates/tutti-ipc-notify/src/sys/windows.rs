//! Windows: an unnamed auto-reset event, duplicated into the child's process. (`WaitOnAddress`
//! is documented for one process only, so it is not used.) A timeout is a whole number of
//! milliseconds, rounded up, and fires when the system timer next ticks: late by up to a tick unless
//! the process raised the timer resolution.
#![allow(unsafe_code)]

use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use tutti_ipc_shm::{Handle, Share};
use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle, HANDLE};
use windows_sys::Win32::System::Threading::{
    CreateEventW, GetCurrentProcess, INFINITE, SetEvent, WaitForSingleObject,
};

use crate::protocol::Park;

/// The event the notifier sets while the waiter is parked.
#[derive(Debug)]
pub(crate) struct Os(OwnedHandle);

impl Os {
    pub(crate) fn create() -> io::Result<Os> {
        // SAFETY: no security attributes and no name: the event is private to this process until
        // `share` duplicates it into a child; auto-reset, initially not set.
        let event = unsafe { CreateEventW(ptr::null(), 0, 0, ptr::null()) };
        if event.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `event` is a handle just created and owned by nobody else.
        Ok(Os(unsafe { OwnedHandle::from_raw_handle(event.cast()) }))
    }

    pub(crate) fn open(handle: Option<Handle>) -> io::Result<Os> {
        let raw = handle
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?
            .get();
        let source = usize::try_from(raw)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?
            as HANDLE;
        duplicate(source).map(Os)
    }

    pub(crate) fn open_owned(handle: Option<OwnedHandle>) -> io::Result<Os> {
        handle
            .map(Os)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))
    }

    pub(crate) fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.0.try_clone().map(Some)
    }

    /// A duplicate of the event for the child: [`Share::handle`] duplicates it again into the
    /// child's process, so nothing is inherited.
    pub(crate) fn share(&self) -> io::Result<Option<Share>> {
        Ok(Some(Share::from_handle(self.0.try_clone()?)))
    }

    pub(crate) fn try_clone(&self) -> io::Result<Os> {
        self.0.try_clone().map(Os)
    }
}

fn duplicate(source: HANDLE) -> io::Result<OwnedHandle> {
    let mut copy: HANDLE = ptr::null_mut();
    // SAFETY: duplicates `source` within this process; an invalid handle fails with an error.
    let duplicated = unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            source,
            GetCurrentProcess(),
            &mut copy,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if duplicated == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `copy` is a handle `DuplicateHandle` just made, owned by nobody else.
    Ok(unsafe { OwnedHandle::from_raw_handle(copy.cast()) })
}

impl Park for Os {
    fn park(&self, _word: &AtomicU32, _expected: u32, timeout: Duration) {
        // Round up to a whole millisecond; `INFINITE` is `u32::MAX`, which a timeout never reaches.
        let millis = timeout
            .as_nanos()
            .div_ceil(1_000_000)
            .min(u128::from(INFINITE - 1)) as u32;
        // SAFETY: the handle is an open event owned by `self`. A signalled event, a timeout and an
        // error all mean "look at the word again", so the result is not used. An event left set by
        // a notification that raced a timeout makes this return at once once: the caller's loop reads the
        // word, finds it still parked and calls again.
        unsafe { WaitForSingleObject(self.0.as_raw_handle().cast(), millis) };
    }

    fn unpark(&self, _word: &AtomicU32) {
        // SAFETY: the handle is an open event owned by `self`.
        unsafe { SetEvent(self.0.as_raw_handle().cast()) };
    }
}
