use std::fmt;

/// The sequence number of a request, which names its reply.
///
/// Sequence numbers count up by one from 1 in each epoch and wrap at 2^32; they are compared in
/// wrapping order, so a `Seq` is `Eq` and `Hash` but not `Ord`.
///
/// A `Seq` also remembers its epoch: after a [`restart`](crate::Requester::restart) it names no
/// request of the new one, and it is not equal to the `Seq` that reuses its number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Seq {
    pub(crate) epoch: u32,
    pub(crate) number: u32,
}

impl Seq {
    /// Returns the number.
    #[must_use]
    pub fn get(self) -> u32 {
        self.number
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.number.fmt(f)
    }
}

/// What a [`Responder`](crate::Responder) took from the ring: the request's number, how many of its
/// bytes were copied into the caller's buffer and how many requests were passed over. The bytes
/// themselves are in the buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Received {
    /// The request's sequence number: give it to [`Responder::reply`](crate::Responder::reply).
    pub seq: Seq,
    /// The bytes copied into the caller's buffer: the request's length, or the buffer's if shorter.
    pub len: usize,
    /// How many older requests the responder passed over to reach this one (the requester sent
    /// them faster than they were taken).
    pub skipped: u32,
}

/// What a [`Requester`](crate::Requester) has lost and discarded since it was made. All are
/// counts, never reset on read, and a [`restart`](crate::Requester::restart) does not reset them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RequesterCounts {
    /// Replies that arrived after the `recv` that waited for them had given up, and were not asked
    /// for again; they went to no other request.
    pub late: u64,
    /// Replies that were never made or were overwritten before they were read: the responder moved
    /// past the request, or the ring went round.
    pub skipped: u64,
    /// Copies of a reply thrown away because the slot was overwritten while it was read.
    pub torn: u64,
    /// Replies of an earlier epoch found in a slot and ignored: an old responder still running
    /// after a restart.
    pub stale: u64,
    /// Requests the ring lost: a slot was reused for a new request while the request in it had
    /// been neither answered nor passed over by the responder.
    pub overwritten: u64,
}

/// What a [`Responder`](crate::Responder) has lost and discarded. Counts, never reset on read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResponderCounts {
    /// Requests passed over because a newer one was waiting.
    pub skipped: u64,
    /// Copies of a request thrown away because the slot was overwritten while it was read.
    pub torn: u64,
}
