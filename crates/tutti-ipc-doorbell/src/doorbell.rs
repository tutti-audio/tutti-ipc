use std::io;
use std::process::Command;
use std::time::{Duration, Instant};

use tutti_ipc_shm::{Handle, SharedU32};

use crate::error::{CreateError, OpenError, ShareError};
use crate::protocol::{self, IDLE, Waited};
use crate::sync::Ordering;
use crate::sys::Os;

/// Whether a wait ended because time ran out, as [`std::sync::WaitTimeoutResult`] does for a
/// condition variable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitTimeoutResult(bool);

impl WaitTimeoutResult {
    /// Returns `true` if the wait ended because the time ran out, `false` if it was rung.
    #[must_use]
    pub fn timed_out(&self) -> bool {
        self.0
    }
}

impl From<Waited> for WaitTimeoutResult {
    fn from(waited: Waited) -> Self {
        WaitTimeoutResult(waited == Waited::TimedOut)
    }
}

/// A wake-up between two processes: one side [`ring`](Doorbell::ring)s, the other waits for it
/// with a deadline.
///
/// A doorbell is a level, not a count: two rings before a wait are one wake, as a `Thread::unpark`
/// before a `park` is. A ring that nobody has waited for yet is kept until the next wait, so a
/// ring is never lost to the order the two sides run in; a wait that times out consumes nothing.
///
/// It lives on one 32-bit word of a [`Region`](tutti_ipc_shm::Region), which both processes map.
/// Use one waiter and one ringer per doorbell, and a second doorbell for the other direction.
///
/// [`ring`](Doorbell::ring) and the `wait_*` methods never allocate and never take a lock. A
/// ring is one atomic swap, plus a system call only when the waiter is asleep. A wait is atomic
/// operations, plus the system's sleep (one call, again when woken spuriously) only when there is
/// no ring to take and time is left: a deadline already past makes no system call.
///
/// What the system provides:
///
/// - Linux: `futex(2)` on the word, without `FUTEX_PRIVATE_FLAG`.
/// - macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
///   on the word, with `OS_SYNC_WAIT_ON_ADDRESS_SHARED`.
/// - Windows: an auto-reset event, shared by handle inheritance. A timeout is a whole number of
///   milliseconds, rounded up, and a timed-out wait returns when the system timer next ticks (15.6
///   ms by default; less if the process raised the timer resolution with `timeBeginPeriod`).
///
/// Nothing reports a dead peer: a wait on a killed peer's doorbell ends at its deadline.
///
/// ```
/// use std::time::Duration;
/// use tutti_ipc_doorbell::Doorbell;
/// use tutti_ipc_shm::{Format, Region};
///
/// let region = Region::create(64, &Format { magic: *b"doorbell", version: 1, layout: 0 })?;
/// let bell = Doorbell::create(region.atomic_u32(0)?)?;
/// bell.ring();
/// bell.ring();
/// assert!(!bell.wait_timeout(Duration::ZERO).timed_out(), "the rings are one wake");
/// assert!(bell.wait_timeout(Duration::ZERO).timed_out(), "and it was consumed");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Doorbell {
    word: SharedU32,
    os: Os,
}

impl Doorbell {
    /// Lays a doorbell over `word`, a zeroed word of a region, and sets it idle.
    ///
    /// # Errors
    ///
    /// [`CreateError::Io`] on Windows when the system cannot create the event.
    pub fn create(word: SharedU32) -> Result<Doorbell, CreateError> {
        let os = Os::create()?;
        word.store(IDLE, Ordering::Release);
        Ok(Doorbell { word, os })
    }

    /// Opens the doorbell a parent created over `word`, with the [`Handle`] its
    /// [`share_with`](Doorbell::share_with) returned. The word keeps the state the parent left.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is empty or does not name an event.
    pub fn open(word: SharedU32, handle: Handle) -> Result<Doorbell, OpenError> {
        Ok(Doorbell {
            word,
            os: Os::open(handle)?,
        })
    }

    /// Arranges for the child that `command` spawns to inherit what the doorbell needs besides its
    /// word, and returns the [`Handle`] to give the child for [`Doorbell::open`].
    ///
    /// Linux and macOS need nothing: the handle is [`Handle::EMPTY`]. Call it on every OS, so the
    /// code is the same. Windows: the event's handle is marked inheritable and stays so.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to mark the event inheritable.
    pub fn share_with(&self, command: &mut Command) -> Result<Handle, ShareError> {
        Ok(self.os.share_with(command)?)
    }

    /// Returns a second doorbell on the same word, owned separately, as
    /// [`File::try_clone`](std::fs::File::try_clone) does.
    ///
    /// # Errors
    ///
    /// The system's error when it cannot duplicate the event (Windows).
    pub fn try_clone(&self) -> io::Result<Doorbell> {
        Ok(Doorbell {
            word: self.word.clone(),
            os: self.os.try_clone()?,
        })
    }

    /// Rings: wakes the waiter, or makes its next wait return at once.
    pub fn ring(&self) {
        protocol::ring(&self.os, &self.word);
    }

    /// Waits for a ring for at most `dur`, as [`Condvar::wait_timeout`](std::sync::Condvar::wait_timeout)
    /// does. A ring consumed here is visible with everything the ringer wrote before it.
    ///
    /// A `dur` of zero takes a ring if there is one and returns at once, with no system call.
    pub fn wait_timeout(&self, dur: Duration) -> WaitTimeoutResult {
        match Instant::now().checked_add(dur) {
            Some(deadline) => self.wait_deadline(deadline),
            // A duration too long to be an instant: wait as long as the system allows, repeatedly.
            None => loop {
                let waited =
                    protocol::wait(&self.os, &self.word, || Some(Duration::from_secs(1 << 20)));
                if waited == Waited::Woken {
                    return waited.into();
                }
            },
        }
    }

    /// Waits for a ring until `deadline`. A deadline already past takes a ring if there is one and
    /// returns at once, with no system call: it is the non-blocking form.
    pub fn wait_deadline(&self, deadline: Instant) -> WaitTimeoutResult {
        protocol::wait(&self.os, &self.word, || {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
        })
        .into()
    }
}
