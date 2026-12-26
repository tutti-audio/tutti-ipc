use std::io;
use std::time::{Duration, Instant};

use tutti_ipc_shm::{Handle, OwnedHandle, Share, SharedU32};

use crate::error::{CreateError, OpenError, ShareError};
use crate::protocol::{self, IDLE, Waited};
use crate::sync::Ordering;
use crate::sys::Os;

/// Tells whether a wait ended because its time ran out.
///
/// It is like [`std::sync::WaitTimeoutResult`], which a condition variable returns. See
/// [`Listener::wait_timeout`] for an example.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitTimeoutResult(bool);

impl WaitTimeoutResult {
    /// Returns `true` if the time ran out, and `false` if the listener was notified.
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

/// Creates a [`Notifier`] and a [`Listener`] on `word`, as [`std::sync::mpsc::channel`] creates a
/// sender and a receiver.
///
/// `word` is a 32-bit number in a [`Region`](tutti_ipc_shm::Region). This call sets it to the idle
/// state, so use a word that nothing else uses.
///
/// The two ends are for two processes, or two threads. To give one to a child process, see
/// [`Notifier::share`] and [`Listener::share`].
///
/// # Errors
///
/// Returns [`CreateError::Io`] on Windows if the system cannot create the event.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tutti_ipc_notify::channel;
/// use tutti_ipc_shm::{Format, Region};
///
/// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
/// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
///
/// // Nothing has been notified yet.
/// assert!(listener.wait_timeout(Duration::ZERO).timed_out());
/// notifier.notify();
/// assert!(!listener.wait_timeout(Duration::ZERO).timed_out());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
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

/// The end that wakes: [`notify`](Notifier::notify) wakes the [`Listener`].
///
/// If the listener is not waiting yet, its next wait returns at once. A notification is never lost,
/// whichever side gets there first. It is a flag and not a count, as with
/// [`Thread::unpark`](std::thread::Thread::unpark) before [`park`](std::thread::park).
///
/// `notify` is one atomic swap, plus a system call only when the listener is asleep. It never
/// allocates and never takes a lock, so it is safe to call from an audio thread.
///
/// A word has one [`Listener`]. If a second thread must wake it too, give that thread a
/// [`try_clone`](Notifier::try_clone) of the notifier.
///
/// See [`channel`] for an example. This is the counterpart, across processes, of the
/// [`Notifier`](https://docs.rs/tutti-rt-notify) in `tutti-rt-notify`.
#[derive(Debug)]
pub struct Notifier {
    word: SharedU32,
    os: Os,
}

impl Notifier {
    /// Opens, in a child process, the notifier its parent shared.
    ///
    /// `word` is the same word of the same region. `handle` is the number [`Share::handle`]
    /// returned for [`share`](Notifier::share), or `None` if `share` returned nothing. The word
    /// keeps the state the parent left.
    ///
    /// The handle is taken: it now belongs to the notifier and is closed with it, so it opens only
    /// once. Open it before this process starts a child of its own.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError::Io`] on Windows if `handle` is `None`, was not given to this process or
    /// was taken already.
    ///
    /// # Examples
    ///
    /// The parent sends two numbers, one for the region and, on Windows only, one for the notifier:
    ///
    /// ```no_run
    /// use tutti_ipc_notify::Notifier;
    /// use tutti_ipc_shm::{Format, Handle, Region};
    ///
    /// fn open(region: Handle, event: Option<Handle>) -> Result<Notifier, Box<dyn std::error::Error>> {
    ///     let format = Format { magic: *b"notifier", version: 1, layout: 0 };
    ///     let region = Region::open(region, &format)?;
    ///     Ok(Notifier::open(region.atomic_u32(0)?, event)?)
    /// }
    /// ```
    pub fn open(word: SharedU32, handle: Option<Handle>) -> Result<Notifier, OpenError> {
        Ok(Notifier {
            word,
            os: Os::open(handle)?,
        })
    }

    /// Opens a notifier from a handle this process owns.
    ///
    /// Use it when the handle arrived in a message. `handle` is what
    /// [`try_clone_to_owned`](Notifier::try_clone_to_owned) gave the sender, or `None` if it gave
    /// nothing. The handle now belongs to the notifier and is closed with it.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError::Io`] on Windows if `handle` is `None`.
    ///
    /// # Examples
    ///
    /// A second notifier, built as another process would build it:
    ///
    /// ```
    /// use std::time::Duration;
    /// use tutti_ipc_notify::{Notifier, channel};
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
    /// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
    ///
    /// let sent = notifier.try_clone_to_owned()?; // `None` except on Windows
    /// let other = Notifier::open_owned(region.atomic_u32(0)?, sent)?;
    /// other.notify();
    /// assert!(!listener.wait_timeout(Duration::ZERO).timed_out());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open_owned(word: SharedU32, handle: Option<OwnedHandle>) -> Result<Notifier, OpenError> {
        Ok(Notifier {
            word,
            os: Os::open_owned(handle)?,
        })
    }

    /// Returns a copy of what another process needs besides the word, to send in a message.
    ///
    /// The result is for [`Notifier::open_owned`]. It is `None` on Linux and macOS, where the word
    /// is all that is needed. On Windows it is a duplicate of the event.
    ///
    /// # Errors
    ///
    /// Returns the system's error on Windows if it cannot duplicate the event.
    pub fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.os.try_clone_to_owned()
    }

    /// Returns another notifier for the same [`Listener`], for another thread.
    ///
    /// # Errors
    ///
    /// Returns the system's error on Windows if it cannot duplicate the event.
    pub fn try_clone(&self) -> io::Result<Notifier> {
        Ok(Notifier {
            word: self.word.clone(),
            os: self.os.try_clone()?,
        })
    }

    /// Returns what a child process needs, besides the word, to open this notifier.
    ///
    /// Call it before starting the child. If it returns a [`Share`], call [`Share::handle`] after
    /// the start and send the child the number. The child passes that number to [`Notifier::open`].
    ///
    /// On Linux and macOS it returns `None`, because the word is all the child needs.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError::Io`] on Windows if the system refuses to duplicate the event.
    ///
    /// # Platform-specific behavior
    ///
    /// On Windows the event is duplicated into the child (`DuplicateHandle`), where it is
    /// inheritable until the child opens it.
    pub fn share(&self) -> Result<Option<Share>, ShareError> {
        Ok(self.os.share()?)
    }

    /// Wakes the listener, or makes its next wait return at once.
    pub fn notify(&self) {
        protocol::notify(&self.os, &self.word);
    }
}

/// The end that waits for the [`Notifier`].
///
/// [`wait`](Listener::wait) has no deadline. [`wait_timeout`](Listener::wait_timeout) and
/// [`wait_deadline`](Listener::wait_deadline) give up when time runs out. A thread that must not be
/// late, such as an audio thread, uses one of those two.
///
/// # Examples
///
/// Two notifications before a wait are one wake:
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
///
/// # One waiting thread
///
/// A word has one listener, and the waits take `&mut self`. The word can record one sleeper or
/// none, so two threads cannot wait on a shared listener:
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
/// # If the other process dies
///
/// Nothing reports it. A timed wait ends at its deadline. [`wait`](Listener::wait) has none, and
/// ends only when some notifier of the word notifies. A thread that sees the other process exit can
/// do that, with a notifier from [`try_notifier`](Listener::try_notifier).
///
/// # Cost
///
/// A wait that finds a notification takes it and returns at once. Otherwise it sleeps in the
/// system, after spinning if [`set_spin`](Listener::set_spin) asked for that. A wait never
/// allocates and never takes a lock. A deadline already past makes no system call.
///
/// The methods block the calling thread. They are not for an `async` executor.
///
/// # Platform-specific behavior
///
/// * Linux: `futex(2)` on the word, without `FUTEX_PRIVATE_FLAG`.
/// * macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
///   on the word, with `OS_SYNC_WAIT_ON_ADDRESS_SHARED`.
/// * Windows: an auto-reset event, duplicated into the child's process; each end has its own handle
///   to it. A timeout is a high-resolution waitable timer (`CreateWaitableTimerExW`). Windows
///   before 10 version 1803 has no such timer, and there a timed-out wait returns at the next tick
///   of the system timer (15.6 ms by default).
#[derive(Debug)]
pub struct Listener {
    word: SharedU32,
    os: Os,
    /// How long a wait watches the word before it sleeps.
    spin: Duration,
}

impl Listener {
    /// Opens, in a child process, the listener its parent shared.
    ///
    /// `word` is the same word of the same region. `handle` is the number [`Share::handle`]
    /// returned for [`share`](Listener::share), or `None` if `share` returned nothing. The word
    /// keeps the state the parent left.
    ///
    /// The handle is taken: it now belongs to the listener and is closed with it, so it opens only
    /// once. Open it before this process starts a child of its own.
    ///
    /// See [`Notifier::open`] for an example of the same steps.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError::Io`] on Windows if `handle` is `None`, was not given to this process or
    /// was taken already.
    pub fn open(word: SharedU32, handle: Option<Handle>) -> Result<Listener, OpenError> {
        Ok(Listener {
            word,
            os: Os::open(handle)?.waiting(),
            spin: Duration::ZERO,
        })
    }

    /// Opens a listener from a handle this process owns.
    ///
    /// Use it when the handle arrived in a message. `handle` is what
    /// [`try_clone_to_owned`](Listener::try_clone_to_owned) gave the sender, or `None` if it gave
    /// nothing. The handle now belongs to the listener and is closed with it.
    ///
    /// See [`Notifier::open_owned`] for an example of the same steps.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError::Io`] on Windows if `handle` is `None`.
    pub fn open_owned(word: SharedU32, handle: Option<OwnedHandle>) -> Result<Listener, OpenError> {
        Ok(Listener {
            word,
            os: Os::open_owned(handle)?.waiting(),
            spin: Duration::ZERO,
        })
    }

    /// Returns a copy of what another process needs besides the word, to send in a message.
    ///
    /// The result is for [`Listener::open_owned`]. It is `None` on Linux and macOS, and a duplicate
    /// of the event on Windows.
    ///
    /// # Errors
    ///
    /// Returns the system's error on Windows if it cannot duplicate the event.
    pub fn try_clone_to_owned(&self) -> io::Result<Option<OwnedHandle>> {
        self.os.try_clone_to_owned()
    }

    /// Returns a notifier for this listener's own word.
    ///
    /// Use it for a thread of this process that must be able to end this listener's wait.
    ///
    /// # Errors
    ///
    /// Returns the system's error on Windows if it cannot duplicate the event.
    pub fn try_notifier(&self) -> io::Result<Notifier> {
        Ok(Notifier {
            word: self.word.clone(),
            os: self.os.try_clone()?,
        })
    }

    /// Returns what a child process needs, besides the word, to open this listener.
    ///
    /// As [`Notifier::share`], for the listener's end.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError::Io`] on Windows if the system refuses to duplicate the event.
    pub fn share(&self) -> Result<Option<Share>, ShareError> {
        Ok(self.os.share()?)
    }

    /// Sets how long a wait spins before it sleeps.
    ///
    /// To *spin* is to check the word over and over without sleeping. The default is zero: the wait
    /// sleeps at once. A spinning wait returns as soon as the notification arrives, without the
    /// system calls and the delay of waking a sleeping thread. Use it when a reply is expected
    /// within microseconds.
    ///
    /// The price is a CPU core that stays busy for up to `dur` in every wait that has to wait,
    /// whether or not a notification comes. After `dur` the wait sleeps as usual. It never spins
    /// past a wait's deadline.
    ///
    /// # Real-time threads
    ///
    /// Take care on a thread with a real-time priority. While it spins, no thread of lower priority
    /// runs on its core. If the notifying thread is one of those, the notification cannot come
    /// until the spin ends, and every such wait costs all of `dur`. Keep `dur` short, or zero,
    /// unless the two sides run on different cores.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tutti_ipc_notify::channel;
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
    /// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
    /// listener.set_spin(Duration::from_micros(20));
    /// notifier.notify();
    /// assert!(!listener.wait_timeout(Duration::from_millis(5)).timed_out());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn set_spin(&mut self, dur: Duration) {
        self.spin = dur;
    }

    /// Waits for a notification, with no deadline.
    ///
    /// It is like [`Condvar::wait`](std::sync::Condvar::wait), but it never returns without a
    /// notification. Everything the notifier wrote before it notified is visible once this returns.
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_notify::channel;
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
    /// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
    /// notifier.notify();
    /// listener.wait(); // returns at once
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn wait(&mut self) {
        // The clock closure never reports the end, so this returns only by a notification.
        let _ = protocol::wait(
            &self.os,
            &self.word,
            || Some(Duration::from_secs(1 << 20)),
            self.spinner(None),
        );
    }

    /// Waits for a notification for at most `dur`.
    ///
    /// It is like [`Condvar::wait_timeout`](std::sync::Condvar::wait_timeout). Everything the
    /// notifier wrote before it notified is visible once a notification is taken.
    ///
    /// A `dur` of zero takes a notification if there is one and returns at once, with no system
    /// call. A `dur` too long to add to the current [`Instant`] waits with no deadline.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tutti_ipc_notify::channel;
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
    /// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
    /// assert!(listener.wait_timeout(Duration::from_millis(1)).timed_out());
    /// notifier.notify();
    /// assert!(!listener.wait_timeout(Duration::from_millis(1)).timed_out());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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

    /// Waits for a notification until `deadline`.
    ///
    /// A deadline already past takes a notification if there is one and returns at once, with no
    /// system call. This is how to check without waiting.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Instant;
    /// use tutti_ipc_notify::channel;
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
    /// let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
    /// let now = Instant::now();
    /// assert!(listener.wait_deadline(now).timed_out());
    /// notifier.notify();
    /// assert!(!listener.wait_deadline(now).timed_out());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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
