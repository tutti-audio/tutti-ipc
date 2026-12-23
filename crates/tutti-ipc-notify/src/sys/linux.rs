//! Linux: `futex(2)` without `FUTEX_PRIVATE_FLAG`, so the kernel keys the futex on the shared
//! page and a wake from the other process finds the sleeper wherever each maps the page.

use std::io;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use rustix::thread::futex::{self, Timespec};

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

/// A futex timeout is relative, on `CLOCK_MONOTONIC`; a day is far past any deadline a caller sets
/// and the wait loop asks again.
const LONGEST: Duration = Duration::from_secs(24 * 60 * 60);

impl Park for Os {
    fn park(&self, word: &AtomicU32, expected: u32, timeout: Duration) {
        let timeout = timeout.min(LONGEST);
        let timeout = Timespec {
            tv_sec: timeout.as_secs() as _,
            tv_nsec: timeout.subsec_nanos().into(),
        };
        // `EAGAIN` (the word changed), `EINTR` and `ETIMEDOUT` all mean "look at the word again".
        let _ = futex::wait(word, futex::Flags::empty(), expected, Some(&timeout));
    }

    fn unpark(&self, word: &AtomicU32) {
        let _ = futex::wake(word, futex::Flags::empty(), 1);
    }
}
