//! The OS's sleep and wake on the notification's word. Every `unsafe` of the crate is in here.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) use linux::Os;

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub(crate) use macos::Os;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::Os;
