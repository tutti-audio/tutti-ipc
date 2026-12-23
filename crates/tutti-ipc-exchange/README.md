# tutti-ipc-exchange

A request and reply between two processes, against a deadline or waiting as long as it takes, over
`tutti-ipc-shm` and `tutti-ipc-notify`. The parent makes the exchange and either it or its child may
be the one that asks: a ring of slots, wrapping sequence numbers, replies validated after the copy,
late replies counted, a responder that moved on answered at once, a restart epoch, a handle that
ends the waits on a dead peer, and opening from owned handles. `forbid(unsafe_code)`.

An exchange keeps no file descriptor open in either process once its ends are built (Linux and
macOS); the crate docs have the table of what each system does keep.

See the [crate docs](https://docs.rs/tutti-ipc-exchange). Part of [tutti-ipc](../..).

## Licence

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or
[MIT license](../../LICENSE-MIT) at your option.
