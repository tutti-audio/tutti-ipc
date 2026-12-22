//! A request and reply between two processes against a deadline.
//!
//! A [`Requester`] [`send`](Requester::send)s a request and a [`Responder`] answers it with
//! [`reply`](Responder::reply); the requester asks for the reply by its [`Seq`] with
//! [`try_recv`](Requester::try_recv), [`recv_timeout`](Requester::recv_timeout) or
//! [`recv_deadline`](Requester::recv_deadline), as it would from an `mpsc` channel. The two ends
//! share a [`tutti_ipc_shm::Region`] holding a ring of slots and two [`tutti_ipc_notify`] channels
//! that wake whichever side is waiting. Payloads are bytes: the caller serialises.
//!
//! What the crate guarantees:
//!
//! - **Deadlines.** Every wait ends at the deadline the caller gives, whatever the other process
//!   does, including when it is killed. A deadline of "now" is the non-blocking form: there are no
//!   modes.
//! - **A death seen elsewhere ends the wait.** A killed responder says nothing itself; the thread
//!   that sees it exit ends the requester's waits at once with a [`DisconnectHandle`].
//! - **Whole replies to the asked request.** The reply copied out is checked after the copy: a
//!   slot overwritten while it was read is thrown away and counted, and a reply to any other
//!   request, or of an earlier epoch, is never returned.
//! - **One writer per slot.** A reply is written under a claim of its slot (a compare-exchange
//!   from the stamp read before writing), so a second reply to the same request
//!   ([`ReplyError::AlreadyReplied`]) and an old responder racing a new one after a restart
//!   ([`ReplyError::Busy`], [`ReplyError::Superseded`]) are refused before a word is written.
//! - **Lost requests are counted** on both sides: the requester counts the slots it reused while
//!   their request was unanswered ([`RequesterCounts::overwritten`]), the responder the requests it
//!   passed over ([`ResponderCounts::skipped`]).
//! - **Late replies.** A reply that comes after its wait gave up is counted
//!   ([`RequesterCounts::late`]) and goes to no other request: a reply is delivered only to the
//!   `recv` that names its number.
//! - **A responder that moved on is answered at once.** If the responder has replied to a later
//!   request without replying to this one (it takes the newest request and passes over older ones),
//!   the wait ends with [`Skipped`](RecvReplyTimeoutError::Skipped) instead of running out the deadline.
//! - **Restarts.** [`Requester::restart`] starts a new epoch, so a respawned responder is not
//!   mistaken for the one it replaces, nor the old one's late replies for the new one's.
//!
//! One requester and one responder per exchange; make another exchange for another stream. No call
//! that sends, receives, replies, restarts or disconnects allocates or takes a lock. The crate has
//! no `unsafe` code.
//!
//! The responder's end reaches a child process in one of two ways: inherited, through
//! [`Requester::share_with`] before the spawn and [`Responder::open`]; or, for a child already
//! running, as owned handles from [`Requester::try_clone_to_owned`], sent in a message and opened
//! with [`Responder::open_owned`], which leaves nothing open once the responder is dropped.
//!
//! In one process (as `mpsc::channel`):
//!
//! ```
//! use std::time::Duration;
//! use tutti_ipc_exchange::{Layout, channel};
//!
//! let (mut requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;
//! let responder = std::thread::spawn(move || {
//!     let mut buf = [0; 16];
//!     let request = responder.recv_timeout(Duration::from_secs(30), &mut buf).unwrap();
//!     responder.reply(request.seq, &buf[..request.len].to_ascii_uppercase()).unwrap();
//! });
//!
//! let seq = requester.send(b"hello")?;
//! let mut reply = [0; 16];
//! let n = requester.recv_timeout(seq, Duration::from_secs(30), &mut reply)?;
//! assert_eq!(&reply[..n], b"HELLO");
//! # responder.join().unwrap();
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![forbid(unsafe_code)]
// Under `cfg(loom)` only the protocol and its models are built.
#![cfg_attr(loom, allow(dead_code))]
// The crate maps memory between operating system processes and never builds for the web, so
// std's `Instant` is the right clock.
#![allow(clippy::disallowed_types)]

mod core;
mod error;
#[cfg(not(loom))]
mod exchange;
mod layout;
#[cfg(all(test, loom))]
mod loom_models;
mod mem;
#[cfg(not(loom))]
mod region_mem;
mod seqlock;
mod stamp;
mod sync;
mod types;

pub use error::{
    CreateError, OpenError, ParseHandlesError, RecvReplyTimeoutError, ReplyError, SendError,
    ShareError, TryRecvReplyError,
};
#[cfg(not(loom))]
pub use exchange::{DisconnectHandle, Handles, Requester, Responder, Share, channel};
pub use layout::{Layout, LayoutError};
pub use types::{Received, RequesterCounts, ResponderCounts, Seq};
