//! Lets a second process's audio threads be scheduled together with your audio device's thread.
//!
//! This crate is for macOS. It is empty on every other system.
//!
//! A *process* is a running program with memory of its own. A program may run a plugin that might
//! crash in a second process, its *child*. The child then makes sound that the parent's audio
//! thread waits for, a small block of it every few milliseconds.
//!
//! macOS runs the threads that work on one block together when they are in the same *audio
//! workgroup*. A thread that works on a block and is in no workgroup may run late, however little
//! it has to do. Each process gets a workgroup of its own from the audio device, even for the same
//! device. So the parent takes its workgroup and sends the child the workgroup's *name*, a string.
//! The child opens it, and each of its threads that works on a block joins.
//!
//! # Examples
//!
//! Both processes are needed, and a sound device, so these examples are not run. In the parent,
//! which plays on `device`:
//!
//! ```no_run
//! # #[cfg(target_os = "macos")]
//! # fn example(device: u32, send: impl Fn(&str)) -> std::io::Result<()> {
//! use tutti_ipc_workgroup::Workgroup;
//!
//! let workgroup = Workgroup::of_device(device)?;
//! send(workgroup.name()?); // over your own channel to the child
//! # Ok(())
//! # }
//! # fn main() {}
//! ```
//!
//! In the child, on each thread that works on the blocks:
//!
//! ```no_run
//! # #[cfg(target_os = "macos")]
//! # fn example(name: &str) -> std::io::Result<()> {
//! use tutti_ipc_workgroup::Workgroup;
//!
//! let workgroup = Workgroup::open(name)?;
//! let joined = workgroup.join()?;
//! // ... work on blocks ...
//! drop(joined); // the thread leaves
//! # Ok(())
//! # }
//! # fn main() {}
//! ```
//!
//! # Which threads
//!
//! Only join threads whose work the audio device's thread waits for. Give such a thread a time
//! constraint (`THREAD_TIME_CONSTRAINT_POLICY`, macOS's real-time scheduling) first: some versions
//! of macOS refuse a thread without one.
//!
//! # Platform-specific behavior
//!
//! macOS only. The device's workgroup is its `kAudioDevicePropertyIOThreadOSWorkgroup` property.
//! The name is registered with the system's bootstrap server (`bootstrap_register`,
//! `bootstrap_look_up`), and the workgroup travels as a Mach port (`os_workgroup_copy_port`,
//! `os_workgroup_create_with_port`). Threads join with `os_workgroup_join`.

#![cfg(target_os = "macos")]
#![deny(unsafe_code)]

mod sys;
mod workgroup;

pub use workgroup::{Joined, Workgroup};

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
