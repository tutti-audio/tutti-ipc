# tutti-ipc-channel

Ordered messages both ways between a parent process and the child it spawns, with handles passed
from parent to child, over a socket pair (Unix) or a named pipe (Windows) for each
direction. Blocking `send` and
`recv`, no threads, no serialisation.

See the [crate docs](https://docs.rs/tutti-ipc-channel). Part of [tutti-ipc](../..).

## Licence

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or
[MIT license](../../LICENSE-MIT) at your option.
