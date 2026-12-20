//! The word protocol every OS shares: one `u32` in shared memory holds the doorbell's state, and
//! the OS supplies only "sleep while the word is `PARKED`" and "wake the sleeper".
//!
//! States: `IDLE` (nothing rung, nobody sleeping), `RUNG` (a ring is pending), `PARKED` (the
//! waiter is asleep or about to sleep). The ringer only ever stores `RUNG`; the waiter moves the
//! word from `RUNG` to `IDLE` (consuming a ring) and between `IDLE` and `PARKED`. A ring is
//! a level: ringing a `RUNG` word leaves it `RUNG`.
//!
//! The orderings: a ring is a `Release` swap and every consuming operation is an `Acquire`
//! read-modify-write of the word, so what the ringer wrote before the ring is visible to the
//! waiter after the wait returns `Woken`. The three states change only by read-modify-write on
//! this one word, which is totally ordered, so a ring either lands before the waiter announces
//! `PARKED` (the waiter's announcing compare-exchange fails and sees `RUNG`) or after (the ring's
//! swap returns `PARKED` and wakes the sleeper); the OS's "sleep only while the word is still
//! `PARKED`" closes the gap between the announcement and the sleep. No `SeqCst` is needed.

use std::time::Duration;

use crate::sync::{AtomicU32, Ordering};

pub(crate) const IDLE: u32 = 0;
pub(crate) const RUNG: u32 = 1;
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
    /// A ring was consumed.
    Woken,
    /// The deadline passed with no ring.
    TimedOut,
}

/// Rings: the next wait, or the one in progress, returns. Wait-free; a system call only when the
/// waiter is parked.
pub(crate) fn ring<P: Park>(os: &P, word: &AtomicU32) {
    if word.swap(RUNG, Ordering::Release) == PARKED {
        os.unpark(word);
    }
}

/// Consumes a pending ring, if there is one.
fn take(word: &AtomicU32) -> bool {
    word.compare_exchange(RUNG, IDLE, Ordering::Acquire, Ordering::Relaxed)
        .is_ok()
}

/// Waits for a ring. `remaining` answers how long is left (`None`: none, the deadline has
/// passed); it is called before each sleep, so a deadline already past makes no `park` call.
pub(crate) fn wait<P: Park>(
    os: &P,
    word: &AtomicU32,
    mut remaining: impl FnMut() -> Option<Duration>,
) -> Waited {
    if take(word) {
        return Waited::Woken;
    }
    let Some(mut left) = remaining() else {
        return Waited::TimedOut;
    };
    // The word is `IDLE` here (only this thread leaves `RUNG`, and `take` found it not `RUNG`),
    // unless a ring has landed since: then the announcement fails and the ring is ours.
    if word
        .compare_exchange(IDLE, PARKED, Ordering::Acquire, Ordering::Acquire)
        .is_err()
    {
        word.swap(IDLE, Ordering::Acquire);
        return Waited::Woken;
    }
    loop {
        os.park(word, PARKED, left);
        if take(word) {
            return Waited::Woken;
        }
        // Still `PARKED`: a spurious return, an interrupt, or a timeout.
        match remaining() {
            Some(next) => left = next,
            None => break,
        }
    }
    // Out of time. Withdraw the announcement; a ring that landed first is not lost: the failed
    // exchange saw `RUNG`, which this swap consumes.
    match word.compare_exchange(PARKED, IDLE, Ordering::Acquire, Ordering::Acquire) {
        Ok(_) => Waited::TimedOut,
        Err(_) => {
            word.swap(IDLE, Ordering::Acquire);
            Waited::Woken
        }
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

    #[test]
    fn two_rings_before_a_wait_are_one_wake() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        ring(&os, &word);
        ring(&os, &word);
        assert_eq!(wait(&os, &word, expired), Waited::Woken);
        assert_eq!(wait(&os, &word, expired), Waited::TimedOut);
        assert_eq!(os.unparks.get(), 0, "no waiter was parked, so no wake call");
    }

    #[test]
    fn a_past_deadline_never_parks_and_leaves_the_word_idle() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        assert_eq!(wait(&os, &word, expired), Waited::TimedOut);
        assert_eq!(os.parks.get(), 0);
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_wait_that_runs_out_withdraws_its_announcement() {
        let (os, word) = (Recorder::default(), AtomicU32::new(IDLE));
        let mut calls = 0;
        let result = wait(&os, &word, || {
            calls += 1;
            (calls < 3).then_some(Duration::from_secs(1))
        });
        assert_eq!(result, Waited::TimedOut);
        assert_eq!(os.parks.get(), 2, "one park per remaining time given");
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_ring_while_parked_wakes_and_is_consumed_once() {
        let (os, word) = (Recorder::default(), AtomicU32::new(PARKED));
        ring(&os, &word);
        assert_eq!(os.unparks.get(), 1, "the waiter was parked");
        assert_eq!(word.load(Ordering::Relaxed), RUNG);
        assert_eq!(wait(&os, &word, expired), Waited::Woken);
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }

    #[test]
    fn a_ring_that_lands_during_the_last_park_is_not_lost() {
        // The recorder's `park` stands in for the sleep: the ring arrives while "asleep".
        struct RingsWhileParked;
        impl Park for RingsWhileParked {
            fn park(&self, word: &AtomicU32, expected: u32, _timeout: Duration) {
                assert_eq!(word.load(Ordering::Relaxed), expected);
                word.swap(RUNG, Ordering::Release);
            }
            fn unpark(&self, _word: &AtomicU32) {}
        }
        let word = AtomicU32::new(IDLE);
        assert_eq!(
            wait(&RingsWhileParked, &word, || Some(Duration::from_secs(1))),
            Waited::Woken
        );
        assert_eq!(word.load(Ordering::Relaxed), IDLE);
    }
}
