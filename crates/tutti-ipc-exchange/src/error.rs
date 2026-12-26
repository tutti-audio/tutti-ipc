use tutti_ipc_shm::RangeError;

/// The error returned by [`Requester::send`](crate::Requester::send).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SendError {
    /// The request is longer than the layout's request length.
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

/// The error returned by [`Requester::recv`](crate::Requester::recv).
///
/// It is [`std::sync::mpsc::RecvError`] with one more case, [`Skipped`](RecvReplyError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RecvReplyError {
    /// The reply will never come.
    ///
    /// The responder moved past this request without replying to it, or the reply was overwritten,
    /// or the request is from before a restart.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the responder is gone")]
    Disconnected,
}

/// The error returned by [`Responder::reply`](crate::Responder::reply).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ReplyError {
    /// The reply is longer than the layout's reply length.
    #[error("a reply of {len} bytes is longer than the layout's {max}")]
    TooLong {
        /// The reply's length.
        len: usize,
        /// The layout's limit.
        max: usize,
    },
    /// The requester restarted the exchange, so this responder is the old one and its replies are
    /// no longer wanted.
    #[error("the requester restarted the exchange: this responder was superseded")]
    Superseded,
    /// The requester was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the requester is gone")]
    Disconnected,
    /// This request already has its reply.
    ///
    /// A second reply is refused, so that someone reading the first never gets it rewritten under
    /// them.
    #[error("this request was already answered")]
    AlreadyReplied,
    /// Another responder is writing in this reply slot.
    ///
    /// This happens after a restart, when the old responder was in the middle of a reply. Nothing
    /// of this reply is written.
    #[error("the reply slot is being written by another responder")]
    Busy,
}

/// The error returned by [`Requester::try_recv`](crate::Requester::try_recv).
///
/// It is [`std::sync::mpsc::TryRecvError`] with one more case,
/// [`Skipped`](TryRecvReplyError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TryRecvReplyError {
    /// The reply is not there yet.
    #[error("the reply is not there yet")]
    Empty,
    /// The reply will never come.
    ///
    /// The responder moved past this request without replying to it, or the reply was overwritten,
    /// or the request is from before a restart. This is returned at once, never waited for.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the responder is gone")]
    Disconnected,
}

/// The error returned by [`Requester::recv_timeout`](crate::Requester::recv_timeout) and
/// [`recv_deadline`](crate::Requester::recv_deadline).
///
/// It is [`std::sync::mpsc::RecvTimeoutError`] with one more case,
/// [`Skipped`](RecvReplyTimeoutError::Skipped).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RecvReplyTimeoutError {
    /// The deadline passed with no reply.
    ///
    /// A reply that comes later is counted in
    /// [`RequesterCounts::late`](crate::RequesterCounts::late) and goes to no other request.
    #[error("timed out waiting for the reply")]
    Timeout,
    /// The reply will never come.
    ///
    /// The responder moved past this request without replying to it, or the reply was overwritten,
    /// or the request is from before a restart. This is returned at once, never waited for.
    #[error("the responder moved on: the reply will not come")]
    Skipped,
    /// The responder was dropped or [disconnected](crate::DisconnectHandle).
    #[error("the responder is gone")]
    Disconnected,
}

/// The error returned when an exchange cannot be created.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The shared memory could not be created.
    #[error("creating the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::CreateError),
    /// The means of waking the other side could not be created.
    #[error("creating the exchange's notification channel failed")]
    Notify(#[from] tutti_ipc_notify::CreateError),
    /// The shared memory is too small for the layout.
    #[error("the region is too small for the layout")]
    Range(#[from] RangeError),
}

/// The error returned when an exchange cannot be opened.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The shared memory was refused: it is not an exchange, or has another layout, or is not what
    /// the handle names.
    #[error("opening the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::OpenError),
    /// The means of waking the other side was refused.
    #[error("opening the exchange's notification end failed")]
    Notify(#[from] tutti_ipc_notify::OpenError),
    /// The shared memory is too small for the layout.
    #[error("the region is too small for the layout")]
    Range(#[from] RangeError),
    /// A requester has already opened this exchange.
    ///
    /// A second one would number its requests from the start again, and could take the first one's
    /// replies for its own. Make another exchange.
    #[error("this exchange already has had its requester")]
    Opened,
    /// The list of handles has the wrong length. It is one handle, or three on Windows with its
    /// events.
    #[error("an exchange is not {found} handles")]
    Handles {
        /// The number of handles given.
        found: usize,
    },
}

/// The error returned when an exchange cannot be given to a child.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// The shared memory could not be shared.
    #[error("sharing the exchange's region failed")]
    Region(#[from] tutti_ipc_shm::ShareError),
    /// The means of waking the other side could not be shared.
    #[error("sharing the exchange's notification end failed")]
    Notify(#[from] tutti_ipc_notify::ShareError),
}

/// The error returned when text cannot be read as [`Handles`](crate::Handles).
///
/// See [`Handles`](crate::Handles) for an example.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseHandlesError {
    /// There are not three parts separated by `:`.
    #[error("expected three handles separated by ':'")]
    Parts,
    /// A part is not a number or `-`.
    #[error("a handle is not a number or '-'")]
    Handle(#[from] std::num::ParseIntError),
}
