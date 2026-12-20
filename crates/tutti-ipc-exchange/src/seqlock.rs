//! A sequence lock over one `AtomicU64` of a region: the protocol of `tutti_rt_seqlock::SeqCount`
//! (the same word, the same two fences), written over a word that already lives in shared memory
//! because `SeqCount` can only be constructed, not laid over an existing atomic.
//!
//! The words of the block the sequence guards are atomics too (the region's relaxed copies), so a
//! read racing a write copies stale or mixed words that [`read_retry`] discards: there is no data
//! race to make undefined.
//!
//! - Write: [`write_begin`], the data words, [`write_end`].
//! - Read: [`read_begin`], the data words, [`read_retry`].
//!
//! `write_end` stores with `Release` and `read_begin` loads with `Acquire`: a reader that sees a
//! published stamp sees every data word stored before it. `write_begin` stores the busy mark, then
//! a `Release` fence; `read_retry` is an `Acquire` fence, then a `Relaxed` load. The fences pair: a
//! reader whose data load returned a word stored after `write_begin` is synchronised with it, so
//! the load in `read_retry` returns the busy mark or a later stamp, never the one the reader began
//! with. Neither side has a store followed by a load of another location, so no `SeqCst` is needed.

use crate::sync::{AtomicU64, Ordering, fence};

/// The busy mark: a write has begun and not published. Never a stamp.
pub(crate) const BUSY: u64 = u64::MAX;

/// What [`read_begin`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Read {
    /// A write has begun and not published.
    Busy,
    /// Nothing, or not a stamp.
    Unwritten,
    /// The stamp of the last published write.
    Published(u64),
}

/// Marks the block busy: until the next [`write_end`] no reader accepts a copy.
#[inline]
pub(crate) fn write_begin(word: &AtomicU64) {
    word.store(BUSY, Ordering::Relaxed);
    fence(Ordering::Release);
}

/// Claims the block for one writer: marks it busy only if the word still holds `expected`, the
/// stamp the writer read before deciding to write. Returns `false` if it changed (another writer
/// got there first), and nothing is written then. A claimed block is released by [`write_end`] or,
/// if the writer changes its mind before storing any data, [`write_release`].
///
/// This is the one-writer rule made checkable: two writers cannot both hold the claim, so the data
/// words are only ever stored by one of them between a claim and its publish.
#[inline]
pub(crate) fn write_claim(word: &AtomicU64, expected: u64) -> bool {
    let claimed = word
        .compare_exchange(expected, BUSY, Ordering::Acquire, Ordering::Relaxed)
        .is_ok();
    if claimed {
        fence(Ordering::Release);
    }
    claimed
}

/// Gives a claimed block back unchanged: no data was stored since [`write_claim`], so the stamp
/// `previous` it held is still true of the data.
#[inline]
pub(crate) fn write_release(word: &AtomicU64, previous: u64) {
    word.store(previous, Ordering::Release);
}

/// Publishes `stamp` with every data store made since [`write_begin`].
#[inline]
pub(crate) fn write_end(word: &AtomicU64, stamp: u64) {
    debug_assert!(stamp != 0 && stamp != BUSY);
    word.store(stamp, Ordering::Release);
}

/// Loads the word `Acquire`: once it is [`Read::Published`], the data stored before that
/// [`write_end`] is visible.
#[inline]
pub(crate) fn read_begin(word: &AtomicU64) -> Read {
    match word.load(Ordering::Acquire) {
        BUSY => Read::Busy,
        0 => Read::Unwritten,
        stamp => Read::Published(stamp),
    }
}

/// Returns `true` if the reader must discard what it copied: the word no longer holds `stamp`, the
/// one [`read_begin`] returned before the copy.
#[inline]
pub(crate) fn read_retry(word: &AtomicU64, stamp: u64) -> bool {
    fence(Ordering::Acquire);
    word.load(Ordering::Relaxed) != stamp
}
