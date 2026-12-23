//! A request and reply between two processes, against a deadline or waiting as long as it takes.
//!
//! A [`Requester`] [`send`](Requester::send)s a request and a [`Responder`] answers it with
//! [`reply`](Responder::reply); the requester asks for the reply by its [`Seq`] with
//! [`try_recv`](Requester::try_recv), [`recv`](Requester::recv),
//! [`recv_timeout`](Requester::recv_timeout) or [`recv_deadline`](Requester::recv_deadline), as it
//! would from an `mpsc` channel. The two ends share a [`tutti_ipc_shm::Region`] holding a ring of
//! slots and two [`tutti_ipc_notify`] channels that wake whichever side is waiting. Payloads are
//! bytes: the caller serialises.
//!
//! # Who asks
//!
//! The parent makes the exchange and gives the other end to its child. Either may be the one that
//! asks, which the parent chooses by the end it makes:
//!
//! | | the parent makes | the child opens |
//! |---|---|---|
//! | the parent asks | [`Requester::create`] | [`Responder::open`], [`Responder::open_owned`] |
//! | the child asks | [`Responder::create`] | [`Requester::open`], [`Requester::open_owned`] |
//!
//! Everything below holds in both. Two things differ. A [`restart`](Requester::restart), for the
//! replacement of a child that answers, has no counterpart for a child that asks: an exchange has
//! one requester in its life, so its replacement gets an exchange of its own. And an exchange is
//! opened only by the side it was made for: the other's `open` is refused.
//!
//! # Guarantees
//!
//! - **Deadlines.** Every wait with one ends at it, whatever the other process does, including when
//!   it is killed. A deadline of "now" is the non-blocking form: there are no modes.
//! - **A death seen elsewhere ends the wait.** A killed process says nothing itself; the thread
//!   that sees it exit ends the other end's waits at once with a [`DisconnectHandle`]. It is how a
//!   wait with no deadline ([`Requester::recv`], [`Responder::recv`]) ends when the peer dies; a
//!   dropped end (which includes a panic that unwinds past it) ends it by itself. The same handle
//!   stops an end for any other reason.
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
//! `create` returns this process's end and, apart from it, the [`PeerHandles`] the other end is
//! built from. They reach a child process in one of two ways: inherited, through
//! [`PeerHandles::share_with`] before the spawn and `open`; or, for a child already running, as
//! owned handles (`Vec::<OwnedHandle>::from(peer)`), sent in a message and opened with
//! `open_owned`.
//!
//! # What an exchange keeps open
//!
//! An end maps the region and closes the handle it mapped it from, so a process's exchanges cost
//! it no file descriptors on Linux and macOS, however many there are:
//!
//! | | Linux | macOS | Windows |
//! |---|---|---|---|
//! | a [`Requester`] or [`Responder`] | nothing: it waits on a futex in the region | nothing: it waits on a word of the region (`os_sync`) | 4 `HANDLE`s: the event it waits on and a second handle to it for its [`DisconnectHandle`]s, the event it sets, and the timer of its waits (none before Windows 10 version 1803) |
//! | a [`PeerHandles`], until dropped or converted | 1 descriptor, the region's | 1 descriptor | 3 `HANDLE`s: the section and two events |
//! | a [`Share`], until finished or dropped | 1 descriptor | 1 descriptor | 3 `HANDLE`s |
//!
//! A [`DisconnectHandle`] keeps its end's second event handle open (Windows) until it is dropped,
//! also after the end is.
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
//!
//! A child that asks its parent, and waits as long as it takes:
//!
//! ```no_run
//! use std::io::{BufRead, Write};
//! use std::process::{Command, Stdio};
//! use tutti_ipc_exchange::{Handles, Layout, Requester, Responder};
//!
//! # let layout = Layout::new(16, 4096, 2)?;
//! // The parent:
//! let (mut responder, peer) = Responder::create(layout)?;
//! let mut command = Command::new("my-child");
//! command.stdin(Stdio::piped());
//! let share = peer.share_with(&mut command)?;
//! let mut child = command.spawn()?;
//! let handles = share.handles(&child)?;
//! writeln!(child.stdin.as_mut().unwrap(), "{handles}")?;
//! drop(peer); // the child has its own
//! let stop = responder.disconnect_handle();
//! std::thread::spawn(move || {
//!     let _ = child.wait();
//!     stop.disconnect(); // the child is gone: the loop below ends
//! });
//! let mut request = [0; 16];
//! while let Ok(received) = responder.recv(&mut request) {
//!     let _ = responder.reply(received.seq, &request[..received.len]);
//! }
//!
//! // The child:
//! let mut line = String::new();
//! std::io::stdin().read_line(&mut line)?;
//! let mut requester = Requester::open(line.trim().parse::<Handles>()?, layout)?;
//! let gone = requester.disconnect_handle();
//! std::thread::spawn(move || {
//!     // The parent writes nothing more: its end of the pipe closes when it dies.
//!     let _ = std::io::stdin().lock().read_line(&mut String::new());
//!     gone.disconnect();
//! });
//! let seq = requester.send(b"samples")?;
//! let mut reply = [0; 4096];
//! let n = requester.recv(seq, &mut reply)?;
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
mod events;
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
    CreateError, OpenError, ParseHandlesError, RecvReplyError, RecvReplyTimeoutError, ReplyError,
    SendError, ShareError, TryRecvReplyError,
};
#[cfg(not(loom))]
pub use exchange::{DisconnectHandle, Handles, PeerHandles, Requester, Responder, Share, channel};
pub use layout::{Layout, LayoutError};
pub use types::{Received, RequesterCounts, ResponderCounts, Seq};
