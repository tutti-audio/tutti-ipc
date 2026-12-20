//! Notifiers and listeners between two processes (and between two mappings of one region). The test binary is
//! its own child: `two_process child <name> <region> <listens> <notifies>`.
//!
//! The body is in `two_process/real.rs`, so that the loom job (which builds only the protocol, not
//! the real region) finds a `main` and nothing else.

#[cfg(loom)]
fn main() {}

#[cfg(not(loom))]
include!("two_process/real.rs");
