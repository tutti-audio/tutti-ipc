//! Cross-process shared memory: an anonymous region a parent creates and hands to a child.
//!
//! A [`Region`] is a fixed-size block of memory mapped in two processes. The parent
//! [`create`](Region::create)s it with a [`Format`] (magic, version, layout fingerprint), which
//! gives the mapping and, apart from it, a [`RegionHandle`]. It shares the handle with the child it
//! spawns ([`share_with`](RegionHandle::share_with)), and the child [`open`](Region::open)s the
//! region from the [`Handle`] number it was given; both sides check the header before using a
//! byte. Nothing names the region in a file system or object namespace, so no third process can
//! open it.
//!
//! A child that is already running is given a region by sending it an [`OwnedHandle`] (the
//! [`RegionHandle`] converted, or a duplicate of it, sent by `SCM_RIGHTS` on Unix or
//! `DuplicateHandle` on Windows), which it opens with [`open_owned`](Region::open_owned).
//!
//! A mapped region keeps no descriptor or handle open in either process: opening one closes what
//! it was opened from, and the creator's is the [`RegionHandle`], to drop when it has been given
//! away.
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
//! let (region, memory) = Region::create(4096, &FORMAT)?;
//! let mut command = Command::new("my-child");
//! command.stdin(Stdio::piped());
//! let share = memory.share_with(&mut command)?;
//! let mut child = command.spawn()?;
//! let handle = share.handle(&child)?;
//! drop(memory); // the child has its own; `region` needs none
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
#[cfg(windows)]
mod take;

pub use error::{CreateError, OpenError, RangeError, ShareError};
pub use handle::Handle;
pub use region::{Format, Region, RegionHandle, SharedU32, SharedU64};
pub use share::Share;
pub use sys::OwnedHandle;
#[cfg(windows)]
pub use take::take_inherited;
