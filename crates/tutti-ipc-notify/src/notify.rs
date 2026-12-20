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
    /// Returns `true` if the wait ended because the time ran out, `false` if it was notified.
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

/// Makes a notification channel on `word`, a zeroed 32-bit word of a
/// [`Region`](tutti_ipc_shm::Region), and returns its two ends, as [`std::sync::mpsc::channel`] does.
///
/// The two ends are for two processes (or two threads): [`Notifier::share_with`] or
/// [`Listener::share_with`] gives one of them to a child, which opens it with
/// [`Notifier::open`] or [`Listener::open`] over the same word of the region it opened. The word is
/// set idle.
///
/// # Errors
///
/// [`CreateError::Io`] on Windows when the system cannot create the event.
pub fn channel(word: SharedU32) -> Result<(Notifier, Listener), CreateError> {
    let os = Os::create()?;
    let for_listener = os.try_clone()?;
    word.store(IDLE, Ordering::Release);
    Ok((
        Notifier {
            word: word.clone(),
            os,
        },
        Listener {
            word,
            os: for_listener,
        },
    ))
}

/// The end that notifies: [`notify`](Notifier::notify) wakes the [`Listener`], or makes its next
/// wait return at once.
///
/// A notification is a level, not a count: two notifications before a wait are one wake, as a
/// `Thread::unpark` before a `park` is. One is never lost to the order the two sides run in.
///
/// `notify` is one atomic swap, plus a system call only when the listener is asleep; it never
/// allocates and never takes a lock, so it is safe to call from an audio thread. Use one notifier
/// per word.
///
/// This is `tutti-rt-notify`'s [`Notifier`](https://docs.rs/tutti-rt-notify) for another process:
/// there the other side is an `async` future completed from a tick thread in the same process; here
/// the [`Listener`] blocks the calling thread against a deadline and may be in another process.
#[derive(Debug)]
pub struct Notifier {
    word: SharedU32,
    os: Os,
}

impl Notifier {
    /// Opens the notifier a parent created over `word` (the same word of the same region), with the
    /// [`Handle`] its [`share_with`](Notifier::share_with) returned. The word keeps the state the
    /// parent left.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is empty or does not name an event.
    pub fn open(word: SharedU32, handle: Handle) -> Result<Notifier, OpenError> {
        Ok(Notifier {
            word,
            os: Os::open(handle)?,
        })
    }

    /// Arranges for the child that `command` spawns to inherit what this end needs besides its word,
    /// and returns the [`Handle`] to give the child for [`Notifier::open`].
    ///
    /// Linux and macOS need nothing: the handle is [`Handle::EMPTY`]. Call it on every system, so the
    /// code is the same. Windows: the event's handle is marked inheritable and stays so.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to mark the event inheritable.
    pub fn share_with(&self, command: &mut Command) -> Result<Handle, ShareError> {
        Ok(self.os.share_with(command)?)
    }

    /// Notifies: wakes the listener, or makes its next wait return at once.
    pub fn notify(&self) {
        protocol::notify(&self.os, &self.word);
    }
}

/// The end that waits: [`wait_timeout`](Listener::wait_timeout) and
/// [`wait_deadline`](Listener::wait_deadline) block until the [`Notifier`] notifies or time runs
/// out.
///
/// A wait takes the notification if there is one and returns at once; otherwise it sleeps in the
/// system's own primitive. A deadline already past makes no system call. A wait never allocates and
/// never takes a lock. Use one listener per word.
///
/// Nothing reports a dead peer: a wait on a killed peer's notifier ends at its deadline.
///
/// What the system provides:
///
/// - Linux: `futex(2)` on the word, without `FUTEX_PRIVATE_FLAG`.
/// - macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
///   on the word, with `OS_SYNC_WAIT_ON_ADDRESS_SHARED`.
/// - Windows: an auto-reset event, shared by handle inheritance (each end holds its own handle to
///   it). A timeout is a whole number of milliseconds, rounded up, and a timed-out wait returns
///   when the system timer next ticks (15.6 ms by default; less if the process raised the timer
///   resolution with `timeBeginPeriod`).
///
/// Unlike `tutti-rt-notify`'s `Listener::notified()`, which is a future, these methods block the
/// thread: they are for a thread that may wait (a host's audio thread waiting a bounded time for
/// another process), not for an executor.
///
/// ```
/// use std::time::Duration;
/// use tutti_ipc_notify::channel;
/// use tutti_ipc_shm::{Format, Region};
///
/// let region = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
/// let (notifier, listener) = channel(region.atomic_u32(0)?)?;
/// notifier.notify();
/// notifier.notify();
/// assert!(!listener.wait_timeout(Duration::ZERO).timed_out(), "the notifications are one wake");
/// assert!(listener.wait_timeout(Duration::ZERO).timed_out(), "and it was consumed");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Listener {
    word: SharedU32,
    os: Os,
}

impl Listener {
    /// Opens the listener a parent created over `word` (the same word of the same region), with the
    /// [`Handle`] its [`share_with`](Listener::share_with) returned. The word keeps the state the
    /// parent left.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is empty or does not name an event.
    pub fn open(word: SharedU32, handle: Handle) -> Result<Listener, OpenError> {
        Ok(Listener {
            word,
            os: Os::open(handle)?,
        })
    }

    /// As [`Notifier::share_with`], for the listener's end.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to mark the event inheritable.
    pub fn share_with(&self, command: &mut Command) -> Result<Handle, ShareError> {
        Ok(self.os.share_with(command)?)
    }

    /// Waits for a notification for at most `dur`, as
    /// [`Condvar::wait_timeout`](std::sync::Condvar::wait_timeout) does. A notification consumed
    /// here is visible with everything the notifier wrote before it.
    ///
    /// A `dur` of zero takes a notification if there is one and returns at once, with no system call.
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

    /// Waits for a notification until `deadline`. A deadline already past takes a notification if
    /// there is one and returns at once, with no system call: it is the non-blocking form.
    pub fn wait_deadline(&self, deadline: Instant) -> WaitTimeoutResult {
        protocol::wait(&self.os, &self.word, || {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
        })
        .into()
    }
}
