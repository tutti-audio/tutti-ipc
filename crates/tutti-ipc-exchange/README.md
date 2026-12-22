# tutti-ipc-exchange

A request and reply between two processes against a deadline, over `tutti-ipc-shm` and
`tutti-ipc-notify`: a ring of slots, wrapping sequence numbers, replies validated after the copy,
late replies counted, a responder that moved on answered at once, a restart epoch, a handle that
ends the waits on a dead responder, and opening from owned handles. `forbid(unsafe_code)`.

See the [crate docs](https://docs.rs/tutti-ipc-exchange). Part of [tutti-ipc](../..).

## Licence

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or
[MIT license](../../LICENSE-MIT) at your option.
