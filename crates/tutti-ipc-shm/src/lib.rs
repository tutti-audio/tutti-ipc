//! Memory that two processes can both read and write.
//!
//! A *process* is a running program with memory of its own. No other process can see that memory,
//! which is why a program may run a plugin that might crash in a second process: the crash stays
//! there. The two still have to exchange data. *Shared memory* is a block of memory that the system
//! maps into both of them, so that what one writes the other can read without copying it through
//! the system.
//!
//! This crate gives you that block, as a [`Region`]. To reach it, the other process needs a
//! *handle*: the system's token for an open object, called a *file descriptor* on Unix and a
//! `HANDLE` on Windows. The region has no name, so only a process that was given a handle can open
//! it.
//!
//! # Examples
//!
//! Create a region and open it a second time. Here both ends are in one process, and the second
//! [`Region`] stands in for the other process's:
//!
//! ```
//! use std::sync::atomic::Ordering;
//! use tutti_ipc_shm::{Format, Region};
//!
//! // What both sides expect to find: a name, a version and a layout fingerprint.
//! const FORMAT: Format = Format { magic: *b"my-app!!", version: 1, layout: 0 };
//!
//! let (mine, handle) = Region::create(4096, &FORMAT)?;
//! let theirs = Region::open_owned(handle.into(), &FORMAT)?;
//!
//! // One side stores a number, and the other reads it.
//! mine.atomic_u64(0)?.store(440, Ordering::Release);
//! assert_eq!(theirs.atomic_u64(0)?.load(Ordering::Acquire), 440);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Give the region to a process you start. [`share_with`](RegionHandle::share_with) is called
//! before the start and [`Share::handle`] after it, and the child is told the number:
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
//!
//! # Sharing with a child that is already running
//!
//! Send it an [`OwnedHandle`] in a message: the [`RegionHandle`] converted, or a duplicate of it.
//! It goes by `SCM_RIGHTS` on Unix and `DuplicateHandle` on Windows. The child opens it with
//! [`Region::open_owned`].
//!
//! # Reading and writing
//!
//! The other process may write any byte at any moment. So a region gives no `&[u8]` to its
//! contents, only two safe ways in:
//!
//! * atomic numbers ([`SharedU32`], [`SharedU64`]), which both sides can read and change;
//! * copies of a checked range into or out of your own buffer ([`Region::read`],
//!   [`Region::write`]).
//!
//! The crate knows nothing about what you put there. To wake the other process when you have
//! written, use `tutti-ipc-notify`. To send a request and get a reply, use `tutti-ipc-exchange`.
//!
//! # Platform support
//!
//! Linux, macOS 15 and later, and Windows.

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

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
