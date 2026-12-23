//! What a notification needs besides its word on each system, as it travels to a child: nothing on
//! Linux and macOS, an event on Windows.

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub(crate) use unix::{share, take};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{share, take};
