# tutti-ipc-doorbell

Ring and wait with a deadline on one word of a shared memory region: a futex on Linux,
`os_sync_wait_on_address` on macOS 15 and later, an auto-reset event on Windows. A level, not a count;
no allocation, no lock; a deadline already past makes no system call.

See the [crate docs](https://docs.rs/tutti-ipc-doorbell). Part of [tutti-ipc](../..).

Licensed under MIT OR Apache-2.0.
