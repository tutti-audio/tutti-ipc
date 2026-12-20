# tutti-ipc-shm

An anonymous shared memory region a parent creates and hands to a child, with a header both
sides check and access only through atomics and by-value copies. Linux (sealed `memfd`), macOS 15+
(`shm_open` and an immediate `shm_unlink`) and Windows (an unnamed pagefile-backed section).

See the [crate docs](https://docs.rs/tutti-ipc-shm). Part of [tutti-ipc](../..).

Licensed under MIT OR Apache-2.0.
