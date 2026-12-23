//! Windows: an unnamed auto-reset event, duplicated into the child's process. (`WaitOnAddress`
//! is documented for one process only, so it is not used.) A timeout is a
//! high-resolution waitable timer waited on beside the event, as std's `thread::sleep` uses one.
//! Windows before 10 version 1803 has none: there a timeout is the wait's own, which ends when the
//! system timer next ticks.
#![allow(unsafe_code)]

use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use tutti_ipc_shm::{Handle, Share};
use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle, HANDLE};
use windows_sys::Win32::System::Threading::{
    CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, CreateEventW, CreateWaitableTimerExW, GetCurrentProcess,
    INFINITE, SetEvent, SetWaitableTimer, TIMER_ALL_ACCESS, WaitForMultipleObjects,
};

use crate::protocol::Park;

#[derive(Debug)]
pub(crate) struct Os {
    /// The event the notifier sets while the waiter is parked.
    event: OwnedHandle,
    /// Ends a wait on time; `None` in an end that does not wait, and where the system has no
    /// high-resolution timer.
    timer: Option<OwnedHandle>,
}

impl Os {
    /// An end that only sets the event: a timer is for waiting, which [`Os::waiting`] adds.
    fn new(event: OwnedHandle) -> Os {
        Os { event, timer: None }
    }

    /// The same end, ready to wait, with a timer to end its waits on time.
    pub(crate) fn waiting(mut self) -> Os {
        // SAFETY: no security attributes and no name: the timer is private to this process;
        // auto-reset, not set.
        let timer = unsafe {
            CreateWaitableTimerExW(
                ptr::null(),
                ptr::null(),
                CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
                TIMER_ALL_ACCESS,
            )
        };
        // SAFETY: when not null, `timer` is a handle just created and owned by nobody else.
        self.timer =
            (!timer.is_null()).then(|| unsafe { OwnedHandle::from_raw_handle(timer.cast()) });
        self
    }

    pub(crate) fn create() -> io::Result<Os> {
        // SAFETY: no security attributes and no name: the event is private to this process until
        // `share` duplicates it into a child; auto-reset, initially not set.
        let event = unsafe { CreateEventW(ptr::null(), 0, 0, ptr::null()) };
        if event.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `event` is a handle just created and owned by nobody else.
        Ok(Os::new(unsafe {
            OwnedHandle::from_raw_handle(event.cast())
        }))
    }

    pub(crate) fn open(handle: Option<Handle>) -> io::Result<Os> {
        let raw = handle
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?
            .get();
        let source = usize::try_from(raw)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?
            as HANDLE;
        duplicate(source).map(Os::new)
    }

    pub(crate) fn open_owned(handle: Option<OwnedHandle>) -> io::Result<Os> {
        handle
            .map(Os::new)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))
    }

    pub(crate) fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.event.try_clone().map(Some)
    }

    /// A duplicate of the event for the child: [`Share::handle`] duplicates it again into the
    /// child's process, so nothing is inherited.
    pub(crate) fn share(&self) -> io::Result<Option<Share>> {
        Ok(Some(Share::from_handle(self.event.try_clone()?)))
    }

    pub(crate) fn try_clone(&self) -> io::Result<Os> {
        self.event.try_clone().map(Os::new)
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
        let mut handles: [HANDLE; 2] = [self.event.as_raw_handle().cast(), ptr::null_mut()];
        let mut count = 1;
        if let Some(timer) = &self.timer {
            // A negative due time counts from now, in units of 100 ns, rounded up.
            let due = i64::try_from(timeout.as_nanos().div_ceil(100)).map_or(i64::MIN, |due| -due);
            handles[1] = timer.as_raw_handle().cast();
            // SAFETY: the handle is an open timer owned by `self`, `due` lives through the call and
            // there is no completion routine. Setting it clears an earlier wait's time and signal.
            if unsafe { SetWaitableTimer(handles[1], &due, 0, None, ptr::null(), 0) } != 0 {
                count = 2;
            }
        }
        // The wait's own timeout, for when no timer is set: rounded up to a whole millisecond.
        // `INFINITE` is `u32::MAX`, which it never reaches.
        let millis = timeout
            .as_nanos()
            .div_ceil(1_000_000)
            .min(u128::from(INFINITE - 1)) as u32;
        // SAFETY: the first `count` handles are an open event and an open timer owned by `self`. A
        // signalled event, a timeout and an error all mean "look at the word again", so the result
        // is not used. An event left set by a notification that raced a timeout makes this return
        // at once once: the caller's loop reads the word, finds it still parked and calls again.
        unsafe { WaitForMultipleObjects(count, handles.as_ptr(), 0, millis) };
    }

    fn unpark(&self, _word: &AtomicU32) {
        // SAFETY: the handle is an open event owned by `self`.
        unsafe { SetEvent(self.event.as_raw_handle().cast()) };
    }
}
