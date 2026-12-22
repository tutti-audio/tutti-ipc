//! Cross-process shared memory: an anonymous region a parent creates and hands to a child.
//!
//! A [`Region`] is a fixed-size block of memory mapped in two processes. The parent
//! [`create`](Region::create)s it with a [`Format`] (magic, version, layout fingerprint),
//! [`share_with`](Region::share_with)s it with the child it spawns, and the child
//! [`open`](Region::open)s it from the [`Handle`] number it was given; both sides check the header
//! before using a byte. Nothing names the region in a file system or object namespace, so no
//! third process can open it.
//!
//! A child that is already running is given a region by sending it an [`OwnedHandle`]
//! ([`try_clone_to_owned`](Region::try_clone_to_owned), then `SCM_RIGHTS` on Unix or
//! `DuplicateHandle` on Windows), which it opens with [`open_owned`](Region::open_owned). Nothing
//! of that stays open once the region is dropped.
//!
//! The crate knows nothing about what lives in the region. Another process may write any byte at
//! any moment, so a region is read and written only through atomic cells ([`SharedU32`],
//! [`SharedU64`]) and by-value copies of checked ranges ([`Region::read`], [`Region::write`]);
//! there is no reference to shared bytes. The companion crates `tutti-ipc-notify` (wake a
//! peer) and `tutti-ipc-exchange` (request and reply) are built on it.
//!
//! Supported: Linux, macOS 15 and later, and Windows.
//!
//! ```no_run
//! use std::io::Write;
//! use std::process::{Command, Stdio};
//! use tutti_ipc_shm::{Format, Handle, Region};
//!
//! const FORMAT: Format = Format { magic: *b"my-app!!", version: 1, layout: 0 };
//!
//! // The parent:
//! let region = Region::create(4096, &FORMAT)?;
//! let mut command = Command::new("my-child");
//! command.stdin(Stdio::piped());
//! let share = region.share_with(&mut command)?;
//! let mut child = command.spawn()?;
//! let handle = share.handle(&child)?;
//! writeln!(child.stdin.take().unwrap(), "{handle}")?;
//!
//! // The child reads the number from its standard input:
//! # let line = String::new();
//! let region = Region::open(line.trim().parse::<Handle>()?, &FORMAT)?;
//! # child.kill()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![deny(unsafe_code)]

mod error;
mod handle;
mod region;
mod share;
mod sys;

pub use error::{CreateError, OpenError, RangeError, ShareError};
pub use handle::Handle;
pub use region::{Format, Region, SharedU32, SharedU64};
pub use share::Share;
pub use sys::OwnedHandle;
