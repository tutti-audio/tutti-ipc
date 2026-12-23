use tutti_ipc_shm::RangeError;

/// Why [`Requester::send`](crate::Requester::send) refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SendError {
    /// The request is longer than the layout's `request_len`.
    #[error("a request of {len} bytes is longer than the layout's {max}")]
    TooLong {
        /// The request's length.
        len: usize,
        /// The layout's limit.
        max: usize,
    },
    /// The responder was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the responder is gone")]
    Disconnected,
}

/// Why [`Requester::recv`](crate::Requester::recv) returned no reply.
///
/// [`std::sync::mpsc::RecvError`] with one more case, [`Skipped`](RecvReplyError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RecvReplyError {
    /// The responder moved past this request without replying to it, or the ring went round and
    /// overwrote the reply: it will never come.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the responder is gone")]
    Disconnected,
}

/// Why [`Responder::reply`](crate::Responder::reply) refused a reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ReplyError {
    /// The reply is longer than the layout's `reply_len`.
    #[error("a reply of {len} bytes is longer than the layout's {max}")]
    TooLong {
        /// The reply's length.
        len: usize,
        /// The layout's limit.
        max: usize,
    },
    /// The requester restarted the exchange: this responder is an old one and its replies are no
    /// longer wanted.
    #[error("the requester restarted the exchange: this responder was superseded")]
    Superseded,
    /// The requester was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the requester is gone")]
    Disconnected,
    /// This request already has its reply in this epoch; a second reply is refused, so a reader
    /// that began on the first is never handed a rewrite under the same stamp.
    #[error("this request was already answered")]
    AlreadyReplied,
    /// The reply slot is claimed by another writer: an old responder, after a restart, that was
    /// still writing its reply. This reply is dropped and nothing of it is written.
    #[error("the reply slot is being written by another responder")]
    Busy,
}

/// Why [`Requester::try_recv`](crate::Requester::try_recv) returned no reply.
///
/// [`std::sync::mpsc::TryRecvError`] with one more case, [`Skipped`](TryRecvReplyError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TryRecvReplyError {
    /// The reply is not there yet.
    #[error("the reply is not there yet")]
    Empty,
    /// The responder moved past this request without replying to it, or the ring went round and
    /// overwrote the reply: it will never come. Answered at once, never waited out.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped.
    #[error("the responder is gone")]
    Disconnected,
}

/// Why [`Requester::recv_timeout`](crate::Requester::recv_timeout) and
/// [`recv_deadline`](crate::Requester::recv_deadline) returned no reply.
///
/// [`std::sync::mpsc::RecvTimeoutError`] with one more case,
/// [`Skipped`](RecvReplyTimeoutError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RecvReplyTimeoutError {
    /// The deadline passed with no reply. A reply that comes later is counted in
    /// [`RequesterCounts::late`](crate::RequesterCounts::late) and goes to no other request.
    #[error("timed out waiting for the reply")]
    Timeout,
    /// The responder moved past this request without replying to it, or the ring went round and
    /// overwrote the reply: it will never come. Answered at once, never waited out.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped.
    #[error("the responder is gone")]
    Disconnected,
}

/// Why an exchange could not be created.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The shared memory region could not be created.
    #[error("creating the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::CreateError),
    /// A notification channel could not be created.
    #[error("creating the exchange's notification channel failed")]
    Notify(#[from] tutti_ipc_notify::CreateError),
    /// The region is too small for the layout.
    #[error("the region is too small for the layout")]
    Range(#[from] RangeError),
}

/// Why an exchange could not be opened.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The region was refused: not an exchange, another layout, or not what the handle names.
    #[error("opening the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::OpenError),
    /// A notification end was refused.
    #[error("opening the exchange's notification end failed")]
    Notify(#[from] tutti_ipc_notify::OpenError),
    /// The region is too small for the layout.
    #[error("the region is too small for the layout")]
    Range(#[from] RangeError),
    /// A requester has opened this exchange before. A second one would number its requests from
    /// the start again and could take the first one's replies for its own: make another exchange.
    #[error("this exchange already has had its requester")]
    Opened,
    /// The list of owned handles is not the length an exchange's is (one, or three with the
    /// Windows events).
    #[error("an exchange is not {found} handles")]
    Handles {
        /// The number of handles given.
        found: usize,
    },
}

/// Why an exchange could not be shared with a child.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// The region could not be shared.
    #[error("sharing the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::ShareError),
    /// A notification end could not be shared.
    #[error("sharing the exchange's notification end failed")]
    Notify(#[from] tutti_ipc_notify::ShareError),
    /// This end has no other end to give a child: it came from [`channel`](crate::channel), whose
    /// other end is in this process, or a child opened it. Make the exchange with
    /// [`Requester::create`](crate::Requester::create) or
    /// [`Responder::create`](crate::Responder::create).
    #[error("this end has no other end to give a child")]
    NotShareable,
}

/// Why text is not a [`Handles`](crate::Handles).
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseHandlesError {
    /// There are not three parts separated by `:`.
    #[error("expected three handles separated by ':'")]
    Parts,
    /// A part is not a handle.
    #[error("a handle is not a number or '-'")]
    Handle(#[from] std::num::ParseIntError),
}
