//! Ordered messages both ways between a parent process and a child it spawns.
//!
//! The parent makes a [`channel`], gets a [`HandleSender`] and a [`Receiver`], and gives the
//! [`ChildEnd`] to the child it spawns; the child [`open`]s it and gets a [`Sender`] and a
//! [`HandleReceiver`]. A message is a run of bytes; messages keep their boundaries and arrive in
//! the order they were sent. From parent to child a message can carry up to [`MAX_HANDLES`]
//! operating system handles (file descriptors on Unix).
//!
//! `send` blocks until the message is written and `recv` until one message has arrived. There are
//! no threads and no serialisation here. Each sender and receiver is [`Send`], so one thread can
//! send while another receives. Neither direction waits for the other.
//!
//! It is a socket pair (Unix) or a named pipe (Windows) for each direction.
//!
//! The channel is not on the child's standard streams, so code in the child that prints or reads
//! cannot touch it.
//!
//! - **The peer gone** is `Disconnected`, for `send` and for `recv`: the process exited or was
//!   killed, or dropped its receiver (ends the peer's `send`) or its sender (ends the peer's
//!   `recv`, after what was sent). No `SIGPIPE` is raised. The two directions of a process that
//!   exits end one after the other, and a message sent just before may be taken and never read.
//! - **Longest message.** Each receiver is made with the longest message it takes. A longer one is
//!   refused by name ([`RecvError::TooLong`]) without a buffer for it: it is read away, its
//!   handles closed, and the channel goes on with the next message.
//! - **Part of a message** followed by end of file is [`RecvError::Truncated`], never a short
//!   message.
//! - **Inheritance.** Nothing the parent or the child starts later gets the channel, with two
//!   limits on Unix: the child must [`open`] it before it starts anything (until then the
//!   descriptor is an inheritable one), and macOS cannot make a socket pair close-on-exec in one
//!   step, so a spawn in another thread of the parent at that moment can keep a copy.
//!
//! **The one rule.** A `recv` or `send` blocked on a child ends when the child exits. To end it
//! while the child is alive (hung, or about to be killed), call
//! [`ShutdownHandle::shutdown`]; do so after a kill too, because a process the child started
//! before [`open`], or the macOS case above, can keep the child's end open.
//!
//! Supported: Linux, macOS 15 and later, and Windows.
//!
//! ```no_run
//! use std::io::Write;
//! use std::process::{Command, Stdio};
//! use tutti_ipc_channel::{Handles, channel, open};
//!
//! // The parent:
//! let (mut sender, mut receiver, child_end) = channel(1 << 20)?;
//! let mut command = Command::new("my-child");
//! command.stdin(Stdio::piped());
//! let share = child_end.share_with(&mut command);
//! let mut child = command.spawn()?;
//! let handles = share.handles(&child)?;
//! writeln!(child.stdin.take().unwrap(), "{handles}")?;
//! sender.send(b"hello")?;
//! let mut message = Vec::new();
//! receiver.recv(&mut message)?;
//!
//! // The child, before it starts anything:
//! let mut line = String::new();
//! std::io::stdin().read_line(&mut line)?;
//! let (mut sender, mut receiver) = open(line.trim().parse::<Handles>()?, 1 << 20)?;
//! let handles = receiver.recv(&mut message)?;
//! sender.send(&message)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![deny(unsafe_code)]

mod ends;
mod error;
mod share;
mod sys;

pub use ends::{
    HandleReceiver, HandleSender, MAX_HANDLES, Receiver, Sender, ShutdownHandle, channel, open,
};
pub use error::{ParseHandlesError, RecvError, SendError};
pub use share::{ChildEnd, Handles, Share};
pub use tutti_ipc_shm::{OwnedHandle, ShareError};
