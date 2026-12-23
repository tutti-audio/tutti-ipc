# tutti-ipc-notify

A `Notifier` and a `Listener` over one word of a shared memory region: `notify` and a wait, with or
without a deadline, across processes (a futex on Linux, `os_sync_wait_on_address` on macOS 15 and later, an
auto-reset event on Windows). A flag, not a queue, as in `tutti-rt-notify`; the listener blocks
instead of being a future. No allocation, no lock; a deadline already past makes no system call.

See the [crate docs](https://docs.rs/tutti-ipc-notify). Part of [tutti-ipc](../..).

## Licence

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or
[MIT license](../../LICENSE-MIT) at your option.
