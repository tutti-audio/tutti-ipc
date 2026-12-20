//! A doorbell between two processes: one side rings, the other waits with a deadline.
//!
//! A [`Doorbell`] lives on one 32-bit word of a [`tutti_ipc_shm::Region`] and wakes a sleeping peer
//! through the operating system's own primitive: a futex on Linux, `os_sync_wait_on_address` on
//! macOS 15 and later, an event on Windows. It is a level, not a count (two rings before a wait are
//! one wake), it never allocates and never takes a lock, and a deadline already past makes no
//! system call. The crate knows nothing about what is rung for.
//!
//! The protocol on the word (`protocol.rs`) is the same on every system and is checked with the
//! loom model checker (`cfg(loom)`); the system layer is a futex-shaped sleep and wake.
//!
//! ```
//! use std::time::{Duration, Instant};
//! use tutti_ipc_doorbell::Doorbell;
//! use tutti_ipc_shm::{Format, Region};
//!
//! let region = Region::create(64, &Format { magic: *b"doorbell", version: 1, layout: 0 })?;
//! let waiter = Doorbell::create(region.atomic_u32(0)?)?;
//! let ringer = waiter.try_clone()?;
//! let thread = std::thread::spawn(move || ringer.ring());
//! let rung = !waiter.wait_deadline(Instant::now() + Duration::from_secs(30)).timed_out();
//! thread.join().unwrap();
//! assert!(rung);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![deny(unsafe_code)]
// Under `cfg(loom)` only the protocol and its models are built.
#![cfg_attr(loom, allow(dead_code))]
// The crate maps memory between operating system processes and never builds for the web, so
// std's `Instant` is the right clock.
#![allow(clippy::disallowed_types)]

#[cfg(not(loom))]
mod doorbell;
mod error;
#[cfg(all(test, loom))]
mod loom_models;
mod protocol;
mod sync;
#[cfg(not(loom))]
mod sys;

#[cfg(not(loom))]
pub use doorbell::{Doorbell, WaitTimeoutResult};
pub use error::{CreateError, OpenError, ShareError};
