use std::io;

/// The error returned when a message is not sent.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SendError {
    /// The other side is gone, this side was shut down, or an earlier send stopped part way.
    #[error("the channel is disconnected")]
    Disconnected,
    /// The message's length does not fit in 32 bits. Nothing was sent.
    #[error("a message of {len} bytes is too long to send")]
    TooLong {
        /// The message's length.
        len: usize,
    },
    /// There are more than [`MAX_HANDLES`](crate::MAX_HANDLES) handles. Nothing was sent.
    #[error("{count} handles are more than one message can carry")]
    TooManyHandles {
        /// The number of handles.
        count: usize,
    },
    /// The operating system refused.
    ///
    /// On Windows this is also the error for sending handles before
    /// [`Share::handles`](crate::Share::handles).
    #[error("sending on the channel failed")]
    Io(#[from] io::Error),
}

/// The error returned when no message is received.
///
/// After [`TooLong`](RecvError::TooLong) the next `recv` takes the next message. After any other
/// error the receiver is finished: every later `recv` returns
/// [`Disconnected`](RecvError::Disconnected).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RecvError {
    /// The other side is gone or this side was shut down, and no part of a message was read.
    #[error("the channel is disconnected")]
    Disconnected,
    /// The message is longer than this receiver accepts. It was read away and its handles were
    /// closed.
    #[error("a message of {len} bytes is longer than the {max} this receiver takes")]
    TooLong {
        /// The message's length.
        len: usize,
        /// The longest this receiver takes.
        max: usize,
    },
    /// The channel ended in the middle of a message.
    #[error("the channel ended inside a message")]
    Truncated,
    /// The other side wrote something that is not a message of this channel.
    ///
    /// Examples are handles sent to a parent, or a number of handles other than the message says.
    #[error("the peer wrote a malformed message")]
    Malformed,
    /// The operating system refused.
    #[error("receiving from the channel failed")]
    Io(#[from] io::Error),
}

/// The error returned when text cannot be read as [`Handles`](crate::Handles).
///
/// See [`Handles`](crate::Handles) for an example.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("expected two handle numbers separated by ':'")]
pub struct ParseHandlesError;
