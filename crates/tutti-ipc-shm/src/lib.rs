//! Cross-process shared memory: an anonymous region a parent creates and hands to a child.
//!
//! A [`Region`] is a fixed-size block of memory mapped in two processes. The parent
//! [`create`](Region::create)s it with a [`Format`] (magic, version, layout fingerprint),
//! [`share_with`](Region::share_with)s it with the child it spawns, and the child
//! [`open`](Region::open)s it from the [`Handle`] number it was given; both sides check the header
//! before using a byte. Nothing names the region in a file system or object namespace, so no
//! third process can open it.
//!
//! The crate knows nothing about what lives in the region. Another process may write any byte at
//! any moment, so a region is read and written only through atomic cells ([`SharedU32`],
//! [`SharedU64`]) and by-value copies of checked ranges ([`Region::read`], [`Region::write`]);
//! there is no reference to shared bytes. The companion crates `tutti-ipc-doorbell` (wake a
//! peer) and `tutti-ipc-exchange` (request and reply) are built on it.
//!
//! Supported: Linux, macOS 15 and later, and Windows.
//!
//! ```no_run
//! use std::process::Command;
//! use tutti_ipc_shm::{Format, Handle, Region};
//!
//! const FORMAT: Format = Format { magic: *b"my-app!!", version: 1, layout: 0 };
//!
//! // The parent:
//! let region = Region::create(4096, &FORMAT)?;
//! let mut command = Command::new("my-child");
//! let handle = region.share_with(&mut command)?;
//! let mut child = command.arg(handle.to_string()).spawn()?;
//!
//! // The child (`std::env::args().nth(1)`):
//! # let argument = String::new();
//! let region = Region::open(argument.parse::<Handle>()?, &FORMAT)?;
//! # child.kill()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![deny(unsafe_code)]

mod error;
mod handle;
mod region;
mod sys;

pub use error::{CreateError, OpenError, RangeError, ShareError};
pub use handle::Handle;
pub use region::{Format, Region, SharedU32, SharedU64};
