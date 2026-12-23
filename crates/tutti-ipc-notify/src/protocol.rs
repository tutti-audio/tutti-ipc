//! The word protocol every OS shares: one `u32` in shared memory holds the notification's state, and
//! the OS supplies only "sleep while the word is `PARKED`" and "wake the sleeper".
//!
//! States: `IDLE` (nothing notified, nobody sleeping), `NOTIFIED` (a notification is pending), `PARKED` (the
//! waiter is asleep or about to sleep). The notifier only ever stores `NOTIFIED`; the waiter moves the
//! word from `NOTIFIED` to `IDLE` (consuming a notification) and between `IDLE` and `PARKED`. A notification is
//! a level: notifying a `NOTIFIED` word leaves it `NOTIFIED`.
//!
//! The word is shared, so another process may store anything in it. A wait ends `Woken` only after
//! it has read `NOTIFIED`, and it writes `PARKED` again before every sleep, so any other value is
//! replaced and the next sleep is a sleep.
//!
//! The orderings: a notification is a `Release` swap and every consuming operation is an `Acquire`
//! read-modify-write of the word, so what the notifier wrote before the notification is visible to the
//! waiter after the wait returns `Woken`. The three states change only by read-modify-write on
//! this one word, which is totally ordered, so a notification either lands before the waiter announces
//! `PARKED` (the announcing swap returns `NOTIFIED`) or after (the notification's
//! swap returns `PARKED` and wakes the sleeper); the OS's "sleep only while the word is still
//! `PARKED`" closes the gap between the announcement and the sleep. No `SeqCst` is needed.

use std::time::Duration;

use crate::sync::{AtomicU32, Ordering, spin_loop};

pub(crate) const IDLE: u32 = 0;
pub(crate) const NOTIFIED: u32 = 1;
pub(crate) const PARKED: u32 = 2;

/// What the OS provides: a futex-shaped sleep and wake on the word.
pub(crate) trait Park {
    /// Sleeps while `*word == expected`, until woken, until `timeout` passes, or spuriously.
    /// Returns at once if the word already differs.
    fn park(&self, word: &AtomicU32, expected: u32, timeout: Duration);

    /// Wakes the sleeper on `word`, if there is one.
    fn unpark(&self, word: &AtomicU32);
}

/// How a wait ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Waited {
    /// A notification was consumed.
    Woken,
    /// The deadline passed with no notification.
    TimedOut,
}

/// Notifies: the next wait, or the one in progress, returns. Wait-free; a system call only when the
/// waiter is parked.
pub(crate) fn notify<P: Park>(os: &P, word: &AtomicU32) {
    if word.swap(NOTIFIED, Ordering::Release) == PARKED {
        os.unpark(word);
    }
}

/// Consumes a pending notification, if there is one.
fn take(word: &AtomicU32) -> bool {
    word.compare_exchange(NOTIFIED, IDLE, Ordering::Acquire, Ordering::Relaxed)
        .is_ok()
}

/// Waits for a notification. `remaining` answers how long is left (`None`: none, the deadline has
/// passed); it is called before each sleep, so a deadline already past makes no `park` call.
///
/// Before the first sleep the waiter watches the word for as long as `spin` answers `true`. `spin`
/// is not called once the deadline has passed, and it must itself answer `false` from the deadline
/// on.
pub(crate) fn wait<P: Park>(
    os: &P,
    word: &AtomicU32,
    mut remaining: impl FnMut() -> Option<Duration>,
    mut spin: impl FnMut() -> bool,
) -> Waited {
    if take(word) {
        return Waited::Woken;
    }
    let Some(mut left) = remaining() else {
        return Waited::TimedOut;
    };
    if spin() {
        loop {
            // A load first: a failing compare-exchange would take the word's cache line from the
            // notifier on every turn. `take` alone consumes, and its `Acquire` is what publishes.
            if word.load(Ordering::Relaxed) == NOTIFIED && take(word) {
                return Waited::Woken;
            }
            spin_loop();
            if !spin() {
                break;
            }
        }
        // Spinning used up time: sleep only for what is left.
        match remaining() {
            Some(next) => left = next,
            // A notification that has just landed stays pending if it is not taken here.
            None if take(word) => return Waited::Woken,
            None => return Waited::TimedOut,
        }
    }
    loop {
        // Announce the sleep. A swap, so that whatever else the word holds is replaced; a
        // notification it replaces is taken here.
        if word.swap(PARKED, Ordering::Acquire) == NOTIFIED {
            word.swap(IDLE, Ordering::Acquire);
            return Waited::Woken;
        }
        os.park(word, PARKED, left);
        if take(word) {
            return Waited::Woken;
        }
        // A spurious return, an interrupt, or a timeout.
        match remaining() {
            Some(next) => left = next,
            None => break,
        }
    }
    // Out of time. Withdraw the announcement; a notification that landed first is not lost: the swap
    // returns `NOTIFIED` and has consumed it.
    if word.swap(IDLE, Ordering::Acquire) == NOTIFIED {
        Waited::Woken
    } else {
        Waited::TimedOut
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::cell::Cell;

    use super::*;

    /// A `Park` that records its calls and never sleeps.
    #[derive(Default)]
    struct Recorder {
        parks: Cell<u32>,
        unparks: Cell<u32>,
    }

    impl Park for Recorder {
        fn park(&self, _word: &AtomicU32, _expected: u32, _timeout: Duration) {
            self.parks.set(self.parks.get() + 1);
        }

        fn unpark(&self, _word: &AtomicU32) {
            self.unparks.set(self.unparks.get() + 1);
        }
    }

    fn expired() -> Option<Duration> {
        None
    }

    fn no_spin() -> bool {
        false
    }

    #[test]
    fn two_notifications_before_a_wait_are_one_wake() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        notify(&os, &word);
        notify(&os, &word);
        assert_eq!(wait(&os, &word, expired, no_spin), Waited::Woken);
        assert_eq!(wait(&os, &word, expired, no_spin), Waited::TimedOut);
        assert_eq!(os.unparks.get(), 0, "no waiter was parked, so no wake call");
    }

    #[test]
    fn a_past_deadline_never_parks_and_leaves_the_word_idle() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        assert_eq!(wait(&os, &word, expired, no_spin), Waited::TimedOut);
        assert_eq!(os.parks.get(), 0);
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_notification_while_spinning_is_taken_at_once_without_parking() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        let mut turns = 0;
        let result = wait(
            &os,
            &word,
            || Some(Duration::from_secs(1)),
            || {
                turns += 1;
                if turns == 2 {
                    notify(&os, &word);
                }
                turns < 10
            },
        );
        assert_eq!(result, Waited::Woken);
        assert_eq!(turns, 2, "the turn that was notified is the last");
        assert_eq!((os.parks.get(), os.unparks.get()), (0, 0), "no system call");
        assert_eq!(word.load(Ordering::Relaxed), IDLE, "consumed");
    }

    #[test]
    fn a_spin_that_outlasts_the_deadline_never_parks() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        let (mut calls, mut turns) = (0, 0);
        let result = wait(
            &os,
            &word,
            // Time is left before the spin and none after it.
            || {
                calls += 1;
                (calls == 1).then_some(Duration::from_secs(1))
            },
            || {
                turns += 1;
                turns < 3
            },
        );
        assert_eq!(result, Waited::TimedOut);
        assert_eq!(os.parks.get(), 0);
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_spin_that_ends_unnotified_parks_for_what_is_left() {
        struct Records(Cell<Duration>);
        impl Park for Records {
            fn park(&self, _word: &AtomicU32, _expected: u32, timeout: Duration) {
                self.0.set(timeout);
            }
            fn unpark(&self, _word: &AtomicU32) {}
        }
        let (os, word) = (Records(Cell::new(Duration::ZERO)), AtomicU32::new(IDLE));
        // Five seconds are left before the spin, three after it, and none after the sleep.
        let mut left = [Some(5), Some(3), None].into_iter();
        let mut turns = 0;
        let result = wait(
            &os,
            &word,
            || left.next().flatten().map(Duration::from_secs),
            || {
                turns += 1;
                turns < 2
            },
        );
        assert_eq!(result, Waited::TimedOut);
        assert_eq!(os.0.get(), Duration::from_secs(3));
    }

    #[test]
    fn a_past_deadline_never_spins() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        let result = wait(&os, &word, expired, || panic!("spun past the deadline"));
        assert_eq!(result, Waited::TimedOut);
    }

    #[test]
    fn a_wait_that_runs_out_withdraws_its_announcement() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        let mut calls = 0;
        let result = wait(
            &os,
            &word,
            || {
                calls += 1;
                (calls < 3).then_some(Duration::from_secs(1))
            },
            no_spin,
        );
        assert_eq!(result, Waited::TimedOut);
        assert_eq!(os.parks.get(), 2, "one park per remaining time given");
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_notification_while_parked_wakes_and_is_consumed_once() {
        let (os, word) = (Recorder::default(), AtomicU32::new(PARKED));
        notify(&os, &word);
        assert_eq!(os.unparks.get(), 1, "the waiter was parked");
        assert_eq!(word.load(Ordering::Relaxed), NOTIFIED);
        assert_eq!(wait(&os, &word, expired, no_spin), Waited::Woken);
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_notification_that_lands_during_the_last_park_is_not_lost() {
        // The recorder's `park` stands in for the sleep: the notification arrives while "asleep".
        struct NotifiesWhileParked;
        impl Park for NotifiesWhileParked {
            fn park(&self, word: &AtomicU32, expected: u32, _timeout: Duration) {
                assert_eq!(word.load(Ordering::Relaxed), expected);
                word.swap(NOTIFIED, Ordering::Release);
            }
            fn unpark(&self, _word: &AtomicU32) {}
        }
        let word = AtomicU32::new(IDLE);
        assert_eq!(
            wait(
                &NotifiesWhileParked,
                &word,
                || Some(Duration::from_secs(1)),
                no_spin
            ),
            Waited::Woken
        );
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    /// A futex whose first sleep is cut short by a peer storing `stray` in the word: it sleeps only
    /// while the word is what the caller expects, so a value left there is a sleep that never
    /// happens.
    struct Stray {
        stray: u32,
        parks: Cell<u32>,
        slept: Cell<u32>,
    }

    impl Park for Stray {
        fn park(&self, word: &AtomicU32, expected: u32, _timeout: Duration) {
            if self.parks.replace(self.parks.get() + 1) == 0 {
                word.store(self.stray, Ordering::Relaxed);
            } else if word.load(Ordering::Relaxed) == expected {
                self.slept.set(self.slept.get() + 1);
            }
        }

        fn unpark(&self, _word: &AtomicU32) {}
    }

    #[test]
    fn a_stray_value_neither_wakes_a_waiter_nor_stops_it_sleeping() {
        for stray in [IDLE, 7] {
            let os = Stray {
                stray,
                parks: Cell::new(0),
                slept: Cell::new(0),
            };
            let word = AtomicU32::new(IDLE);
            let mut left = 3;
            let result = wait(
                &os,
                &word,
                || {
                    left -= 1;
                    (left > 0).then_some(Duration::from_secs(1))
                },
                no_spin,
            );
            assert_eq!(result, Waited::TimedOut, "stray {stray}");
            assert_eq!(
                (os.parks.get(), os.slept.get()),
                (2, 1),
                "every sleep after the stray store is a sleep"
            );
        }
    }

    /// A listener opened over a word that a killed one left `PARKED` has no notification.
    #[test]
    fn a_word_left_parked_is_not_a_notification() {
        let (os, word) = (Recorder::default(), AtomicU32::new(PARKED));
        let mut left = [Some(Duration::from_secs(1)), None].into_iter();
        let result = wait(&os, &word, || left.next().flatten(), no_spin);
        assert_eq!(result, Waited::TimedOut);
    }

    /// A peer that stores any value into the word it shares: neither end panics or waits on it,
    /// whatever it holds, and a past deadline ends every wait.
    #[test]
    fn a_scribbled_word_cannot_panic_or_hang_either_end() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..2000 {
            let word = AtomicU32::new(match round % 4 {
                0 => IDLE,
                1 => NOTIFIED,
                2 => PARKED,
                _ => next() as u32,
            });
            let os = Recorder::default();
            notify(&os, &word);
            let _ = wait(&os, &word, || None, no_spin);
            word.store(next() as u32, Ordering::Relaxed);
            let _ = wait(&os, &word, || None, no_spin);
            word.store(next() as u32, Ordering::Relaxed);
            notify(&os, &word);
        }
    }
}
