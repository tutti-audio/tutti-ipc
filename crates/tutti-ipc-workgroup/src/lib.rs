#![cfg_attr(target_os = "macos", doc = include_str!("../README.md"))]
#![cfg_attr(
    not(target_os = "macos"),
    doc = "macOS workgroups between a parent and a child process. The crate is empty on other systems, as here."
)]
#![cfg(target_os = "macos")]
#![deny(unsafe_code)]

mod sys;
mod workgroup;

pub use workgroup::{Joined, Workgroup};
