use std::io;

/// Why a message was not sent.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SendError {
    /// The peer is gone, or the channel was shut down here, or an earlier send stopped part way.
    #[error("the channel is disconnected")]
    Disconnected,
    /// The message is longer than the 32-bit length in front of it can say. Nothing was sent.
    #[error("a message of {len} bytes is too long to send")]
    TooLong {
        /// The message's length.
        len: usize,
    },
    /// More than [`MAX_HANDLES`](crate::MAX_HANDLES) handles. Nothing was sent.
    #[error("{count} handles are more than one message can carry")]
    TooManyHandles {
        /// The number of handles.
        count: usize,
    },
    /// The operating system refused. On Windows, also a send of handles before
    /// [`Share::handles`](crate::Share::handles).
    #[error("sending on the channel failed")]
    Io(#[from] io::Error),
}

/// Why no message was received.
///
/// After [`TooLong`](RecvError::TooLong) the next `recv` takes the next message. After any other
/// error the receiver is finished: every later `recv` is [`Disconnected`](RecvError::Disconnected).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RecvError {
    /// The peer is gone or the channel was shut down here, and no part of a message was read.
    #[error("the channel is disconnected")]
    Disconnected,
    /// The message is longer than this receiver takes. It was read away and its handles closed.
    #[error("a message of {len} bytes is longer than the {max} this receiver takes")]
    TooLong {
        /// The message's length.
        len: usize,
        /// The longest this receiver takes.
        max: usize,
    },
    /// The channel ended inside a message.
    #[error("the channel ended inside a message")]
    Truncated,
    /// The peer wrote something that is not a message of this channel: handles to a parent, or
    /// another number of handles than the message says.
    #[error("the peer wrote a malformed message")]
    Malformed,
    /// The operating system refused.
    #[error("receiving from the channel failed")]
    Io(#[from] io::Error),
}

/// A text that is not a [`Handles`](crate::Handles).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("expected one handle number, or two separated by ':'")]
pub struct ParseHandlesError;
