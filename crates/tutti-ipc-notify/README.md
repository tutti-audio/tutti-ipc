# tutti-ipc-notify

[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](../../Cargo.toml)

Wake a process that is waiting for another one, for Rust programs.

Two processes can exchange data through shared memory, and the reader has to learn that new data is there. With this crate it sleeps until the writer wakes it, or until a deadline.

- Wake a thread in another process.
- Wait with a deadline, or without one.
- Use it from an audio thread: it does not allocate or lock.

## Example

```toml
[dependencies]
tutti-ipc-notify = { git = "https://github.com/tutti-audio/tutti-ipc" }
tutti-ipc-shm = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

Both ends are in one process here; a child process opens its end over the same shared memory:

```rust
use std::time::Duration;
use tutti_ipc_notify::channel;
use tutti_ipc_shm::{Format, Region};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let format = Format { magic: *b"notifier", version: 1, layout: 0 };
    let (region, _handle) = Region::create(64, &format)?;
    let (notifier, mut listener) = channel(region.atomic_u32(0)?)?;

    notifier.notify();
    assert!(!listener.wait_timeout(Duration::from_millis(5)).timed_out());
    Ok(())
}
```

It runs on Linux, macOS 15 and later, and Windows, and needs Rust 1.100 or later. `cargo doc --open -p tutti-ipc-notify` shows the rest. The crate is part of [tutti-ipc](../..).

## License

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or [MIT license](../../LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
