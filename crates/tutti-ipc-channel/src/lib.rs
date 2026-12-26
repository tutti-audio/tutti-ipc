//! Messages between a program and a process it started, delivered in order.
//!
//! A *process* is a running program with memory of its own. A program may run a plugin that might
//! crash in a second process, its *child*. The two then need to talk: "load this file", "here is
//! your state". A *channel* carries such messages both ways, much as [`std::sync::mpsc`] does
//! between threads. A message is a slice of bytes, which you encode as you like.
//!
//! Sending and receiving *block*: the thread waits until the message is through, however long that
//! takes. Do not call them from an audio thread. For a request with a deadline, use
//! `tutti-ipc-exchange`.
//!
//! # Examples
//!
//! The parent makes a [`channel`], starts the child and sends it two *handle* numbers, the system's
//! tokens for its end of the channel. The child [`open`]s them. This needs two processes, so the
//! example is not run:
//!
//! ```no_run
//! use std::io::Write;
//! use std::process::{Command, Stdio};
//! use tutti_ipc_channel::{Handles, channel, open};
//!
//! // The parent:
//! let (mut sender, mut receiver, child_end) = channel(1 << 20)?; // messages up to 1 MiB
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
//!
//! # The ends
//!
//! | Process | Sends with | Receives with |
//! |---|---|---|
//! | parent | [`HandleSender`] | [`Receiver`] |
//! | child | [`Sender`] | [`HandleReceiver`] |
//!
//! A message from the parent can carry up to [`MAX_HANDLES`] open handles, such as files or
//! [shared memory](tutti_ipc_shm). Each sender and receiver is [`Send`], so one thread can send
//! while another receives. Neither direction waits for the other.
//!
//! The channel does not use the child's standard streams. So code in the child that prints or reads
//! cannot disturb it.
//!
//! # What you can rely on
//!
//! * Messages keep their boundaries and arrive in the order they were sent.
//! * If the other process exits, is killed, or drops its end, calls return `Disconnected` instead
//!   of waiting. No `SIGPIPE` is raised. Dropping a receiver ends the peer's `send`. Dropping a
//!   sender ends the peer's `recv`, after it has received what was sent.
//! * The two directions of an exiting process end one after the other. A message sent just before
//!   may be accepted and never read.
//! * Each receiver has a longest message. A longer one is refused with [`RecvError::TooLong`],
//!   without a buffer for it: it is read away, its handles are closed, and the next message can be
//!   received.
//! * Part of a message followed by the end of the channel is [`RecvError::Truncated`], never a
//!   short message.
//!
//! # A hung child
//!
//! A `send` or `recv` that waits for a child ends when the child exits. To end it while the child
//! is alive, call [`ShutdownHandle::shutdown`] from another thread. Do so after killing the child
//! too: a process the child started before [`open`] can keep its end open, and so can the macOS
//! case below.
//!
//! # Inheritance
//!
//! Nothing that the parent or the child starts later gets the channel, with two limits on Unix:
//!
//! * the child must [`open`] it before it starts anything, because until then its handles are
//!   inheritable;
//! * macOS cannot make a socket pair close-on-exec in one step, so a process that another thread of
//!   the parent starts at that moment can keep a copy.
//!
//! # Platform-specific behavior
//!
//! Linux, macOS 15 and later, and Windows. There are no background threads.
//!
//! * Linux and macOS: a Unix domain socket pair (`socketpair`) for each direction. Handles are file
//!   descriptors, sent with `sendmsg` as `SCM_RIGHTS`. Linux passes `MSG_NOSIGNAL`; macOS sets
//!   `SO_NOSIGPIPE`.
//! * Windows: a named pipe (`CreateNamedPipeW`) for each direction, with overlapped `ReadFile` and
//!   `WriteFile`. Handles are duplicated into the child (`DuplicateHandle`).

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

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
