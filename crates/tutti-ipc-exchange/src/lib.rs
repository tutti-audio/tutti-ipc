//! Send a request to another process and get a reply, waiting no longer than you choose.
//!
//! A *process* is a running program with memory of its own. A program may run a plugin that might
//! crash in a second process, so that the crash stays there. It then has to hand that process some
//! audio and get the result back. An audio thread cannot wait for long: it has a few milliseconds
//! to produce sound. So the wait has a *deadline*, the moment at which it gives up.
//!
//! An *exchange* is the connection this crate makes. One end, the [`Requester`], sends requests.
//! The other, the [`Responder`], answers them. Both use a piece of [shared memory](tutti_ipc_shm),
//! and a request or a reply is a slice of bytes, which you encode as you like.
//!
//! # Examples
//!
//! One request and its reply. Both ends are in one process and one thread here, as
//! [`std::sync::mpsc::channel`] would make them:
//!
//! ```
//! use tutti_ipc_exchange::{Layout, channel};
//!
//! // Requests and replies of up to 16 bytes, with room for 8 of them.
//! let (mut requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;
//!
//! // The asking side:
//! let seq = requester.send(b"hello")?;
//!
//! // The answering side:
//! let mut request = [0; 16];
//! let received = responder.try_recv(&mut request)?;
//! responder.reply(received.seq, &request[..received.len].to_ascii_uppercase())?;
//!
//! // The asking side:
//! let mut reply = [0; 16];
//! let len = requester.try_recv(seq, &mut reply)?;
//! assert_eq!(&reply[..len], b"HELLO");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! With the responder on a thread of its own, each side waits for the other:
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
//! # Two processes
//!
//! The parent makes the exchange and gives the other end to its child. Either of them may be the
//! one that asks:
//!
//! | | the parent makes | the child opens |
//! |---|---|---|
//! | the parent asks | [`Requester::create`] | [`Responder::open`], [`Responder::open_owned`] |
//! | the child asks | [`Responder::create`] | [`Requester::open`], [`Requester::open_owned`] |
//!
//! `create` returns this process's end and the [`PeerHandles`] for the other one. A *handle* is the
//! system's token for an open object, a file descriptor on Unix. A child that you start inherits
//! the handles: call [`PeerHandles::share_with`] before the start, and the child calls `open`. A
//! child that already runs is sent them in a message, and calls `open_owned`.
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
//!
//! Two things differ between the two arrangements. Only a parent that asks can
//! [`restart`](Requester::restart) the exchange for a new child: an exchange has one requester in
//! its life. And an exchange is opened only by the side it was made for.
//!
//! # What you can rely on
//!
//! * Every wait with a deadline ends at it, whatever the other process does, even if it is killed.
//! * A reply is the whole reply to the request you named. A reply that was overwritten while it was
//!   copied is thrown away and counted.
//! * A request the responder passed over is answered at once with
//!   [`Skipped`](RecvReplyTimeoutError::Skipped), instead of running to the deadline.
//! * A reply that comes after its wait gave up never reaches another request.
//! * Each request gets at most one reply. A second one is refused.
//! * No call that sends, receives, replies, restarts or disconnects allocates memory or takes a
//!   lock.
//!
//! A dead process says nothing by itself. A thread that sees it exit ends the other side's waits
//! with a [`DisconnectHandle`]. Dropping an end, also during a panic, has the same effect.
//!
//! One exchange joins one requester and one responder. For a second stream of requests, make a
//! second exchange.
//!
//! # Which type?
//!
//! To send messages that are all delivered, in order, use `tutti-ipc-channel`. It may block, so it
//! is not for an audio thread. To only wake the other process, use `tutti-ipc-notify`.
//!
//! # Platform-specific behavior
//!
//! Linux, macOS 15 and later, and Windows. An end maps the shared memory and closes the handle it
//! mapped it from. On Linux and macOS an exchange therefore costs no file descriptors once its ends
//! are built:
//!
//! | | Linux | macOS | Windows |
//! |---|---|---|---|
//! | a [`Requester`] or [`Responder`] | nothing: it waits on a futex in the region | nothing: it waits on a word of the region (`os_sync`) | 4 `HANDLE`s: the event it waits on and a second handle to it for its [`DisconnectHandle`]s, the event it sets, and the timer of its waits (none before Windows 10 version 1803) |
//! | a [`PeerHandles`], until dropped or converted | 1 descriptor, the region's | 1 descriptor | 3 `HANDLE`s: the section and two events |
//! | a [`Share`], until finished or dropped | 1 descriptor | 1 descriptor | 3 `HANDLE`s |
//!
//! On Windows a [`DisconnectHandle`] keeps its end's second event handle open until it is dropped,
//! also after the end is.
//!
//! # Safety
//!
//! The crate has no `unsafe` code.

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

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
