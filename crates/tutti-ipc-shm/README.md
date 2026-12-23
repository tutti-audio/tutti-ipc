# tutti-ipc-shm

An anonymous shared memory region a parent creates and hands to a child, with a header both
sides check and access only through atomics and by-value copies. A running child opens one from an
owned handle it was sent. The mapped `Region` keeps no descriptor open: the handle is a separate
`RegionHandle`, to drop once it is given away. Linux (sealed `memfd`), macOS 15+
(`shm_open` and an immediate `shm_unlink`) and Windows (an unnamed pagefile-backed section).

See the [crate docs](https://docs.rs/tutti-ipc-shm). Part of [tutti-ipc](../..).

## Licence

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or
[MIT license](../../LICENSE-MIT) at your option.
