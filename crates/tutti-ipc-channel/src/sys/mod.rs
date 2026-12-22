//! The OS layer: the sockets or pipes, the passing of handles and the ways to end a wait. Every
//! `unsafe` of the crate lives in this module.
//!
//! Both systems give the same items. `Reader::read` returns 0 when the channel has ended, for
//! whatever reason, and `Writer` fails with `BrokenPipe` when it has.

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub(crate) use unix::{ChildEnd, Reader, Share, Stop, Writer, open, pair};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{ChildEnd, Reader, Share, Stop, Writer, open, pair};
