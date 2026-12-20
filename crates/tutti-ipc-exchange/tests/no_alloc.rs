//! Once an exchange is built, neither end allocates or frees: a counting allocator on the
//! threads that send, wait, take and reply.
//!
//! The body is in `no_alloc/real.rs`, so that the loom job (which builds only the protocol, not the
//! real region) compiles this file with its docs and nothing else.

#[cfg(not(loom))]
include!("no_alloc/real.rs");
