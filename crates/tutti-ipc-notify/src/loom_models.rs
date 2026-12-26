//! Loom models of the word protocol, run with `--cfg loom` (CI's environment sets it). The system's
//! sleep is replaced by a model of it:
//!
//! - `Blocking` is a futex: it sleeps only if the word still equals `expected`, checked under a
//!   lock that `unpark` also takes. A wake the protocol fails to send is a deadlock, which loom
//!   reports.
//! - `Spurious` returns at once, as a futex may. Nothing in it synchronises, so only the word's
//!   own orderings carry data between the threads, and a deadline that runs out is one more
//!   interleaving.
//!
//! What each model catches, by the change that makes it fail:
//!
//! - `a_notification_wakes_a_parked_waiter`: a `notify` that stores `NOTIFIED` and loads the old
//!   state in two steps instead of one `swap` (a waiter that parks between them is never woken:
//!   deadlock); a `notify` that skips `unpark` when the old state was `PARKED`; a `wait` that
//!   sleeps without first announcing `PARKED`.
//! - `a_consumed_notification_publishes_what_came_before_it`: `Release` weakened to `Relaxed` in
//!   `notify`'s swap; `Acquire` weakened to `Relaxed` in `take` (a notification found on the way in
//!   or after a sleep), in both swaps after an announcement that found `NOTIFIED`, or in the
//!   withdrawing swap: the waiter returns `Woken` and reads the old payload. So does a spin that
//!   returns `Woken` on its `Relaxed` load without `take`.
//! - `a_notification_is_delivered_exactly_once`: a withdrawal that is a plain `store(IDLE)` instead
//!   of a swap that is looked at (a notification that landed first is swallowed: neither wait
//!   returns `Woken`), and a `take` that does not clear the word (the notification wakes twice).
//! - `notifications_are_never_lost_and_never_invented`: a `notify` that counts instead of setting a
//!   level (more wakes than notifications); a wait that leaves `NOTIFIED` set after `Woken` (a
//!   later wait wakes for a notification that was already consumed).
//! - `two_notifiers_reach_the_one_waiter`: two threads with a notifier each, as
//!   `Notifier::try_clone` gives. A wait that consumes the later notification but misses what the
//!   earlier notifier wrote (a `swap` in `notify` that is not a read-modify-write, or is weakened
//!   from `Release`) ends with the waiter asleep for good: deadlock, or a stale read.
//!
//! The models of one notifier run with no spin and with one turn, so a notification can land
//! before, during and after it.

use std::time::Duration;

use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;

use crate::protocol::{IDLE, Park, Waited, notify, wait};
use crate::sync::{AtomicU32, Ordering};

struct Blocking {
    lock: Mutex<()>,
    sleeper: Condvar,
}

impl Blocking {
    fn new() -> Blocking {
        Blocking {
            lock: Mutex::new(()),
            sleeper: Condvar::new(),
        }
    }
}

impl Park for Blocking {
    fn park(&self, word: &AtomicU32, expected: u32, _timeout: Duration) {
        let guard = self.lock.lock().unwrap();
        if word.load(Ordering::Acquire) == expected {
            let _guard = self.sleeper.wait(guard).unwrap();
        }
    }

    fn unpark(&self, _word: &AtomicU32) {
        let _guard = self.lock.lock().unwrap();
        self.sleeper.notify_all();
    }
}

struct Spurious;

impl Park for Spurious {
    fn park(&self, _word: &AtomicU32, _expected: u32, _timeout: Duration) {
        thread::yield_now();
    }

    fn unpark(&self, _word: &AtomicU32) {}
}

/// A spin of `turns` looks at the word, where a real one is measured by the clock.
fn spins(turns: u32) -> impl FnMut() -> bool {
    let mut left = turns;
    move || {
        let more = left > 0;
        left = left.saturating_sub(1);
        more
    }
}

/// The spins each model of one notifier runs with: none and one turn. A second turn repeats the
/// first.
const SPINS: [u32; 2] = [0, 1];

/// A clock that allows `parks` sleeps and then reports the deadline passed. A spin takes one more
/// reading, after it.
fn allow(parks: u32) -> impl FnMut() -> Option<Duration> {
    let mut left = parks;
    move || {
        if left == 0 {
            None
        } else {
            left -= 1;
            Some(Duration::from_secs(1))
        }
    }
}

#[test]
fn a_notification_wakes_a_parked_waiter() {
    for turns in SPINS {
        loom::model(move || {
            let shared = Arc::new((Blocking::new(), AtomicU32::new(IDLE)));
            let notifier = {
                let shared = shared.clone();
                thread::spawn(move || notify(&shared.0, &shared.1))
            };
            // Never out of time: the only way out is the notification, so a lost wake is a deadlock.
            let waited = wait(
                &shared.0,
                &shared.1,
                || Some(Duration::from_secs(1)),
                spins(turns),
            );
            assert_eq!(waited, Waited::Woken);
            notifier.join().unwrap();
            assert_eq!(shared.1.load(Ordering::Relaxed), IDLE);
        });
    }
}

#[test]
fn a_consumed_notification_publishes_what_came_before_it() {
    for turns in SPINS {
        loom::model(move || {
            let shared = Arc::new((AtomicU32::new(IDLE), AtomicU32::new(0)));
            let notifier = {
                let shared = shared.clone();
                thread::spawn(move || {
                    shared.1.store(42, Ordering::Relaxed);
                    notify(&Spurious, &shared.0);
                })
            };
            if wait(&Spurious, &shared.0, allow(2 + turns), spins(turns)) == Waited::Woken {
                assert_eq!(shared.1.load(Ordering::Relaxed), 42);
            }
            notifier.join().unwrap();
        });
    }
}

#[test]
fn a_notification_is_delivered_exactly_once() {
    for turns in SPINS {
        loom::model(move || {
            let word = Arc::new(AtomicU32::new(IDLE));
            let notifier = {
                let word = word.clone();
                thread::spawn(move || notify(&Spurious, &word))
            };
            let first = wait(&Spurious, &word, allow(1 + turns), spins(turns));
            notifier.join().unwrap();
            // The notification has happened. If the first wait missed it, this one gets it; if the first
            // wait took it, this one finds nothing.
            let second = wait(&Spurious, &word, || None, spins(0));
            let expected = if first == Waited::Woken {
                (Waited::Woken, Waited::TimedOut)
            } else {
                (Waited::TimedOut, Waited::Woken)
            };
            assert_eq!((first, second), expected);
            assert_eq!(word.load(Ordering::Relaxed), IDLE);
        });
    }
}

#[test]
fn notifications_are_never_lost_and_never_invented() {
    for turns in SPINS {
        loom::model(move || {
            let word = Arc::new(AtomicU32::new(IDLE));
            let notifier = {
                let word = word.clone();
                thread::spawn(move || {
                    notify(&Spurious, &word);
                    notify(&Spurious, &word);
                })
            };
            let mut wakes = 0;
            if wait(&Spurious, &word, allow(1 + turns), spins(turns)) == Waited::Woken {
                wakes += 1;
            }
            notifier.join().unwrap();
            while wait(&Spurious, &word, || None, spins(0)) == Waited::Woken {
                wakes += 1;
            }
            // Two notifications are one or two wakes (two if the first was taken before the second), never none
            // and never more.
            assert!(
                (1..=2).contains(&wakes),
                "{wakes} wakes for two notifications"
            );
            assert_eq!(word.load(Ordering::Relaxed), IDLE);
        });
    }
}

#[test]
fn two_notifiers_reach_the_one_waiter() {
    loom::model(|| {
        let shared = Arc::new((
            Blocking::new(),
            AtomicU32::new(IDLE),
            [AtomicU32::new(0), AtomicU32::new(0)],
        ));
        let notifiers = [0, 1].map(|i| {
            let shared = shared.clone();
            thread::spawn(move || {
                shared.2[i].store(1, Ordering::Relaxed);
                notify(&shared.0, &shared.1);
            })
        });
        // Never out of time: each notification must be seen with what came before it.
        while shared
            .2
            .iter()
            .any(|flag| flag.load(Ordering::Relaxed) == 0)
        {
            let waited = wait(
                &shared.0,
                &shared.1,
                || Some(Duration::from_secs(1)),
                spins(0),
            );
            assert_eq!(waited, Waited::Woken);
        }
        for notifier in notifiers {
            notifier.join().unwrap();
        }
    });
}
