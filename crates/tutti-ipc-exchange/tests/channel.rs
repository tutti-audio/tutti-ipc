//! An exchange between threads of one process, over the real region and notification channels.
//!
//! The body is in `channel/real.rs`, so that the loom job (which builds only the protocol, not the
//! real region) compiles this file with its docs and nothing else.

#[cfg(not(loom))]
include!("channel/real.rs");
