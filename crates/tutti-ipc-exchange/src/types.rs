use std::fmt;

/// The number of a request, which names its reply.
///
/// [`Requester::send`](crate::Requester::send) returns one, and the `recv` methods take it. Numbers
/// count up from 1 and wrap after 2^32 - 1. They are compared in wrapping order, so a `Seq` can be
/// tested for equality and hashed but not ordered.
///
/// A `Seq` also remembers which [restart](crate::Requester::restart) it belongs to. After a restart
/// it names no request, and it is not equal to the new `Seq` with the same number.
///
/// See [`Requester`](crate::Requester) for an example.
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

/// A request the [`Responder`](crate::Responder) took.
///
/// The bytes of the request are in the buffer you passed. This says which request it is and how
/// many bytes arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Received {
    /// The request's number. Pass it to [`Responder::reply`](crate::Responder::reply).
    pub seq: Seq,
    /// The number of bytes copied into your buffer: the request's length, or the buffer's if that
    /// is shorter.
    pub len: usize,
    /// The number of older requests passed over to reach this one.
    ///
    /// The requester sent them faster than they were taken.
    pub skipped: u32,
}

/// What a [`Requester`](crate::Requester) has lost or thrown away since it was made.
///
/// The counts are never reset by reading them, or by a [`restart`](crate::Requester::restart). See
/// [`Requester::counts`](crate::Requester::counts).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RequesterCounts {
    /// Replies that arrived after the wait for them gave up, and were not asked for again.
    ///
    /// They go to no other request. A later `recv` call is what notices and counts them.
    pub late: u64,
    /// Requests whose wait timed out and whose reply turned out never to come.
    ///
    /// The responder passed the request over, or the slot was reused, or a restart forgot it.
    pub skipped: u64,
    /// Copies of a reply thrown away because it was overwritten while it was read.
    pub torn: u64,
    /// Replies from before a restart, found and ignored: an old responder was still running.
    pub stale: u64,
    /// Requests lost because their slot was needed for a new one before the responder answered them
    /// or passed them over.
    pub overwritten: u64,
}

/// What a [`Responder`](crate::Responder) has lost or thrown away since it was made.
///
/// The counts are never reset by reading them. See [`Responder::counts`](crate::Responder::counts).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResponderCounts {
    /// Requests passed over because a newer one was waiting.
    pub skipped: u64,
    /// Copies of a request thrown away because it was overwritten while it was read.
    pub torn: u64,
}
