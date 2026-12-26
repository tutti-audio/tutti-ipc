//! Wakes a process that is waiting for another one.
//!
//! Two processes can exchange data through [shared memory](tutti_ipc_shm), but the reader has to
//! learn that new data is there. Checking again and again wastes a CPU core. With this crate the
//! reader sleeps, and the writer wakes it.
//!
//! A waiting side often cannot wait forever. An audio thread, for one, has to hand over sound on
//! time even if the other process has crashed. So a wait can have a *deadline*: the moment at which
//! it gives up.
//!
//! [`channel`] makes the two ends, a [`Notifier`] and a [`Listener`], over one 32-bit number (a
//! word) in a [`Region`](tutti_ipc_shm::Region).
//!
//! # Examples
//!
//! Notify, then wait. Both ends are in one process here and in one thread:
//!
//! ```
//! use std::time::Duration;
//! use tutti_ipc_notify::channel;
//! use tutti_ipc_shm::{Format, Region};
//!
//! let format = Format { magic: *b"notifier", version: 1, layout: 0 };
//! let (region, _handle) = Region::create(64, &format)?;
//! let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;
//!
//! notifier.notify(); // the side that has news
//! let result = listener.wait_timeout(Duration::from_millis(5)); // the side that waits
//! assert!(!result.timed_out());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! With the notifier on another thread, the listener sleeps until it is woken:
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
//!
//! # What a notification is
//!
//! It is a flag, not a queue: two notifications before a wait wake the listener once. It carries no
//! data. Put the data in the region first, and then notify.
//!
//! Neither side allocates memory or takes a lock. A wait whose deadline has already passed makes no
//! system call.
//!
//! # The other end in another process
//!
//! [`Notifier::share`] or [`Listener::share`] gives one end to a child process that you start. The
//! child opens it with [`Notifier::open`] or [`Listener::open`] over the same word of the region.
//!
//! # Which type?
//!
//! To wake an `async` task inside one process, use `tutti-rt-notify`, which has the same names.
//! Here the waiting side blocks its thread, and may be in another process. For a request and a
//! reply, use `tutti-ipc-exchange`.
//!
//! # Platform-specific behavior
//!
//! * Linux: `futex(2)` on the word, without `FUTEX_PRIVATE_FLAG`.
//! * macOS 15 and later: `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any`
//!   on the word, with the shared flag.
//! * Windows: an auto-reset event (`CreateEventW`), beside the word.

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

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
