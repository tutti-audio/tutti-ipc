//! The memory the protocol touches: a few named atomic words and two payload areas per slot.
//! The shipped implementation is a region's cells (`RegionMem`); the loom models supply
//! loom's atomics.

use crate::sync::AtomicU64;

/// A word of the header or a slot.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Cell {
    /// The current epoch, which the requester sets.
    Epoch,
    /// The stamp of the newest request, or 0.
    RequestHead,
    /// The stamp of the newest reply, or 0.
    ReplyHead,
    /// The requester's "gone" word: `stamp::gone(epoch)` once it has dropped.
    RequesterGone,
    /// The responder's "gone" word.
    ResponderGone,
    /// A slot's request sequence word.
    RequestStamp(usize),
    /// A slot's request length.
    RequestLen(usize),
    /// A slot's reply sequence word.
    ReplyStamp(usize),
    /// A slot's reply length.
    ReplyLen(usize),
}

/// A slot's payload area.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Part {
    Request(usize),
    Reply(usize),
}

pub(crate) trait Mem {
    fn cell(&self, cell: Cell) -> &AtomicU64;

    /// Copies the start of `part` into `buf`, as relaxed atomic loads.
    fn read(&self, part: Part, buf: &mut [u8]);

    /// Copies `data` to the start of `part`, as relaxed atomic stores.
    fn write(&self, part: Part, data: &[u8]);
}

/// The notifying end of a notification channel the protocol uses.
pub(crate) trait Notify {
    fn notify(&self);
}

/// The waiting end of a notification channel the protocol uses.
pub(crate) trait Listen {
    /// Waits for a notification until `deadline`, or for as long as it takes if there is none.
    fn wait(&mut self, deadline: Option<std::time::Instant>) -> Wake;
}

/// How a [`Listen::wait`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wake {
    Notified,
    TimedOut,
}
