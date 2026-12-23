use std::io;
use std::time::{Duration, Instant};

use tutti_ipc_shm::{Handle, OwnedHandle, Share, SharedU32};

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
/// The two ends are for two processes (or two threads): [`Notifier::share`] or
/// [`Listener::share`] gives one of them to a child, which opens it with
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
            os: for_listener.waiting(),
            spin: Duration::ZERO,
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
/// allocates and never takes a lock, so it is safe to call from an audio thread. A word has one
/// [`Listener`]; another thread that must wake it takes a [`try_clone`](Notifier::try_clone).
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
    /// [`Handle`] its [`share`](Notifier::share) gave (`None` where it gave none). The word keeps the state the
    /// parent left.
    ///
    /// The handle is taken: it is the notifier's from here on and is closed with it, so it opens
    /// once. Open it before this process starts a child of its own.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is `None`, was not given to this process or was
    /// taken already.
    pub fn open(word: SharedU32, handle: Option<Handle>) -> Result<Notifier, OpenError> {
        Ok(Notifier {
            word,
            os: Os::open(handle)?,
        })
    }

    /// As [`open`](Notifier::open), with a handle this process owns, received in a message: what
    /// [`try_clone_to_owned`](Notifier::try_clone_to_owned) gave the sender, `None` where it gave
    /// none. The handle is the notifier's from here on and is closed with it.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is `None`.
    pub fn open_owned(word: SharedU32, handle: Option<OwnedHandle>) -> Result<Notifier, OpenError> {
        Ok(Notifier {
            word,
            os: Os::open_owned(handle)?,
        })
    }

    /// Returns an owned duplicate of what another process needs besides the word, to send it for
    /// [`Notifier::open_owned`]: `None` on Linux and macOS, on Windows the event.
    ///
    /// # Errors
    ///
    /// The system's error on Windows when it cannot duplicate the event.
    pub fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.os.try_clone_to_owned()
    }

    /// Returns another notifier for the same word and [`Listener`], for another thread.
    ///
    /// # Errors
    ///
    /// The system's error on Windows when it cannot duplicate the event.
    pub fn try_clone(&self) -> io::Result<Notifier> {
        Ok(Notifier {
            word: self.word.clone(),
            os: self.os.try_clone()?,
        })
    }

    /// Returns what the child needs besides the word, to finish with [`Share::handle`] after the
    /// spawn and send the number to the child for [`Notifier::open`]: `None` on Linux and macOS,
    /// where the word is everything; on Windows the event, duplicated into the child's process,
    /// where it is inheritable until it is opened.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to duplicate the event.
    pub fn share(&self) -> Result<Option<Share>, ShareError> {
        Ok(self.os.share()?)
    }

    /// Notifies: wakes the listener, or makes its next wait return at once.
    pub fn notify(&self) {
        protocol::notify(&self.os, &self.word);
    }
}

/// The end that waits: [`wait`](Listener::wait) blocks until the [`Notifier`] notifies, and
/// [`wait_timeout`](Listener::wait_timeout) and [`wait_deadline`](Listener::wait_deadline) until it
/// does or time runs out.
///
/// A wait takes the notification if there is one and returns at once; otherwise it sleeps in the
/// system's own primitive, after spinning if [`set_spin`](Listener::set_spin) asks for it. A
/// deadline already past makes no system call. A wait never allocates and never takes a lock. Use
/// one listener per word.
///
/// The waits take `&mut self`: the word tells one sleeper apart from none, so one thread waits at a
/// time, and a listener shared between threads cannot be waited on.
///
/// ```compile_fail,E0596
/// fn wait_from_two_threads(listener: &tutti_ipc_notify::Listener) {
///     std::thread::scope(|scope| {
///         scope.spawn(|| listener.wait());
///         scope.spawn(|| listener.wait());
///     });
/// }
/// ```
///
/// Nothing reports a dead peer: a wait on a killed peer's notifier ends at its deadline, and
/// [`wait`](Listener::wait), which has none, ends only when another notifier of the word notifies
/// (one from [`try_notifier`](Listener::try_notifier), for a thread that sees the peer die).
///
/// What the system provides:
///
/// - Linux: `futex(2)` on the word, without `FUTEX_PRIVATE_FLAG`.
/// - macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
///   on the word, with `OS_SYNC_WAIT_ON_ADDRESS_SHARED`.
/// - Windows: an auto-reset event, duplicated into the child's process (each end holds its own
///   handle to it). A timeout is a high-resolution waitable timer. Before Windows 10 version 1803, which
///   has none, a timed-out wait returns when the system timer next ticks (15.6 ms by default).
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
/// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
/// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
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
    /// How long a wait watches the word before it sleeps.
    spin: Duration,
}

impl Listener {
    /// Opens the listener a parent created over `word` (the same word of the same region), with the
    /// [`Handle`] its [`share`](Listener::share) gave (`None` where it gave none). The word keeps the state the
    /// parent left.
    ///
    /// The handle is taken: it is the listener's from here on and is closed with it, so it opens
    /// once. Open it before this process starts a child of its own.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is `None`, was not given to this process or was
    /// taken already.
    pub fn open(word: SharedU32, handle: Option<Handle>) -> Result<Listener, OpenError> {
        Ok(Listener {
            word,
            os: Os::open(handle)?.waiting(),
            spin: Duration::ZERO,
        })
    }

    /// As [`open`](Listener::open), with a handle this process owns, received in a message: what
    /// [`try_clone_to_owned`](Listener::try_clone_to_owned) gave the sender, `None` where it gave
    /// none. The handle is the listener's from here on and is closed with it.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] on Windows when `handle` is `None`.
    pub fn open_owned(word: SharedU32, handle: Option<OwnedHandle>) -> Result<Listener, OpenError> {
        Ok(Listener {
            word,
            os: Os::open_owned(handle)?.waiting(),
            spin: Duration::ZERO,
        })
    }

    /// Returns an owned duplicate of what another process needs besides the word, to send it for
    /// [`Listener::open_owned`]: `None` on Linux and macOS, on Windows the event.
    ///
    /// # Errors
    ///
    /// The system's error on Windows when it cannot duplicate the event.
    pub fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.os.try_clone_to_owned()
    }

    /// Returns a notifier of this listener's own word, for a thread of this process that must end
    /// this listener's wait.
    ///
    /// # Errors
    ///
    /// The system's error on Windows when it cannot duplicate the event.
    pub fn try_notifier(&self) -> io::Result<Notifier> {
        Ok(Notifier {
            word: self.word.clone(),
            os: self.os.try_clone()?,
        })
    }

    /// As [`Notifier::share`], for the listener's end.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to duplicate the event.
    pub fn share(&self) -> Result<Option<Share>, ShareError> {
        Ok(self.os.share()?)
    }

    /// Sets how long a wait that finds no notification spins before it sleeps. The default is
    /// zero: it sleeps at once.
    ///
    /// A spinning wait watches the word and returns as soon as the notification lands, without the
    /// system calls of a sleep and a wake and without the delay of waking a sleeping thread. In
    /// exchange it keeps a core busy for up to `dur` in every wait that has to wait, whether or not
    /// a notification comes. It is for a reply expected within microseconds; after `dur` the wait
    /// sleeps as usual. It never spins past a wait's deadline.
    ///
    /// Take care on a thread with a real-time priority. While it spins, no thread of lower priority
    /// runs on its core, and if the notifying thread is one of them on the same core, the
    /// notification cannot come until the spin ends: every such wait then costs the whole of
    /// `dur`. Keep `dur` short, or zero, unless the two sides run on different cores.
    pub fn set_spin(&mut self, dur: Duration) {
        self.spin = dur;
    }

    /// Waits for a notification with no deadline, as
    /// [`Condvar::wait`](std::sync::Condvar::wait) does, but never returns spuriously. A
    /// notification consumed here is visible with everything the notifier wrote before it.
    pub fn wait(&mut self) {
        // The clock closure never reports the end, so this returns only by a notification.
        let _ = protocol::wait(
            &self.os,
            &self.word,
            || Some(Duration::from_secs(1 << 20)),
            self.spinner(None),
        );
    }

    /// Waits for a notification for at most `dur`, as
    /// [`Condvar::wait_timeout`](std::sync::Condvar::wait_timeout) does. A notification consumed
    /// here is visible with everything the notifier wrote before it.
    ///
    /// A `dur` of zero takes a notification if there is one and returns at once, with no system call.
    pub fn wait_timeout(&mut self, dur: Duration) -> WaitTimeoutResult {
        match Instant::now().checked_add(dur) {
            Some(deadline) => self.wait_deadline(deadline),
            // A duration too long to be an instant ends only by a notification.
            None => {
                self.wait();
                Waited::Woken.into()
            }
        }
    }

    /// Waits for a notification until `deadline`. A deadline already past takes a notification if
    /// there is one and returns at once, with no system call: it is the non-blocking form.
    pub fn wait_deadline(&mut self, deadline: Instant) -> WaitTimeoutResult {
        let remaining = || {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
        };
        protocol::wait(
            &self.os,
            &self.word,
            remaining,
            self.spinner(Some(deadline)),
        )
        .into()
    }

    /// Whether a wait goes on spinning: `true` until `spin` has passed since the first call, or
    /// until `deadline` if that is sooner. With a `spin` of zero it reads no clock.
    fn spinner(&self, deadline: Option<Instant>) -> impl FnMut() -> bool {
        let spin = self.spin;
        let mut end = None;
        move || {
            if spin.is_zero() {
                return false;
            }
            let now = Instant::now();
            // A spin too long to be an instant ends at the deadline, or not at all.
            let end = *end.get_or_insert_with(|| match (now.checked_add(spin), deadline) {
                (Some(end), Some(deadline)) => Some(end.min(deadline)),
                (end, deadline) => end.or(deadline),
            });
            end.is_none_or(|end| now < end)
        }
    }
}

#[cfg(test)]
mod tests {
    use tutti_ipc_shm::{Format, Region};

    use super::*;

    /// A wait with no deadline takes a notification that is pending and one made while it waits.
    #[test]
    fn a_wait_with_no_deadline_ends_at_a_notification() {
        let format = Format {
            magic: *b"notifier",
            version: 1,
            layout: 0,
        };
        let (region, _) = Region::create(64, &format).unwrap();
        let (notifier, mut listener) = channel(region.atomic_u32(0).unwrap()).unwrap();
        // A hang guard: a wait that never ends fails the run.
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(600));
            std::process::exit(2);
        });
        notifier.notify();
        listener.wait();
        assert!(
            listener.wait_timeout(Duration::ZERO).timed_out(),
            "consumed"
        );
        let thread = std::thread::spawn(move || notifier.notify());
        listener.wait();
        thread.join().unwrap();
    }

    /// However long the spin, a wait ends at its deadline, and one already past does not spin.
    #[test]
    fn a_spin_ends_at_the_deadline() {
        let format = Format {
            magic: *b"notifier",
            version: 1,
            layout: 0,
        };
        let (region, _) = Region::create(64, &format).unwrap();
        let (_notifier, mut listener) = channel(region.atomic_u32(0).unwrap()).unwrap();
        // A hang guard: a spin that ignores the deadline outlasts it.
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(600));
            std::process::exit(2);
        });
        assert!(!listener.spinner(None)(), "the default is no spin");
        for spin in [Duration::from_secs(3600), Duration::MAX] {
            listener.set_spin(spin);
            assert!(listener.spinner(None)());
            assert!(!listener.spinner(Some(Instant::now()))());
            assert!(listener.wait_timeout(Duration::from_millis(1)).timed_out());
        }
    }

    /// A second notifier, and ends rebuilt from owned handles, all reach the one listener.
    #[test]
    fn clones_and_owned_ends_notify_the_same_listener() {
        let format = Format {
            magic: *b"notifier",
            version: 1,
            layout: 0,
        };
        let (region, _) = Region::create(64, &format).unwrap();
        let word = || region.atomic_u32(0).unwrap();
        let (notifier, listener) = channel(word()).unwrap();
        let clone = notifier.try_clone().unwrap();
        let owned = Notifier::open_owned(word(), notifier.try_clone_to_owned().unwrap()).unwrap();
        let mut waiter =
            Listener::open_owned(word(), listener.try_clone_to_owned().unwrap()).unwrap();
        let own = listener.try_notifier().unwrap();
        for notifier in [clone, owned, own] {
            // On another thread and against a wait that may have begun: a real wake.
            let thread = std::thread::spawn(move || notifier.notify());
            assert!(!waiter.wait_timeout(Duration::from_secs(60)).timed_out());
            thread.join().unwrap();
        }
    }
}
