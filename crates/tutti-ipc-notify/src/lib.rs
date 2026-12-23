//! A notification between two processes: one side notifies, the other waits, with or without a
//! deadline.
//!
//! [`channel`] lays a [`Notifier`] and a [`Listener`] over one 32-bit word of a
//! [`tutti_ipc_shm::Region`], as `mpsc::channel` makes a `Sender` and a `Receiver`; each end can be
//! given to a child process. [`Notifier::notify`] wakes a sleeping [`Listener`] through the
//! operating system's own primitive: a futex on Linux, `os_sync_wait_on_address` on macOS 15 and
//! later, an event on Windows. A notification is a level, not a count (two notifications before a
//! wait are one wake), neither side allocates or takes a lock, and a deadline already past makes no
//! system call. The crate knows nothing about what is notified.
//!
//! The name is `tutti-rt-notify`'s: a flag, not a queue. The difference is the waiting side: there
//! it is an `async` future completed from a tick thread in one process; here it is a blocking
//! [`Listener::wait`], [`Listener::wait_timeout`] or [`Listener::wait_deadline`] that may wait on
//! another process.
//!
//! The protocol on the word (`protocol.rs`) is the same on every system and is checked with the
//! loom model checker (`cfg(loom)`); the system layer is a futex-shaped sleep and wake.
//!
//! ```
//! use std::time::{Duration, Instant};
//! use tutti_ipc_notify::channel;
//! use tutti_ipc_shm::{Format, Region};
//!
//! let (region, _) = Region::create(64, &Format { magic: *b"notifier", version: 1, layout: 0 })?;
//! let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
//! let thread = std::thread::spawn(move || notifier.notify());
//! let notified = !listener.wait_deadline(Instant::now() + Duration::from_secs(30)).timed_out();
//! thread.join().unwrap();
//! assert!(notified);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![deny(unsafe_code)]
// Under `cfg(loom)` only the protocol and its models are built.
#![cfg_attr(loom, allow(dead_code))]
// The crate maps memory between operating system processes and never builds for the web, so
// std's `Instant` is the right clock.
#![allow(clippy::disallowed_types)]

mod error;
#[cfg(all(test, loom))]
mod loom_models;
#[cfg(not(loom))]
mod notify;
mod protocol;
mod sync;
#[cfg(not(loom))]
mod sys;

pub use error::{CreateError, OpenError, ShareError};
#[cfg(not(loom))]
pub use notify::{Listener, Notifier, WaitTimeoutResult, channel};
