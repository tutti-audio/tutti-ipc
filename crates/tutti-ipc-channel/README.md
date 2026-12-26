# tutti-ipc-channel

[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](../../Cargo.toml)

Send messages between a program and a process it started, in order.

A program may run a plugin that might crash in a second process. The two still need to talk, and this is the line between them.

- Send messages of any length up to a limit you set, both ways.
- Hand the child open files or shared memory along with a message.
- Find out when the other process has gone.

Sending and receiving wait as long as it takes, so they are not for an audio thread.

## Example

```toml
[dependencies]
tutti-ipc-channel = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

Two processes are needed for a conversation. In one, this shows what happens when the other side is gone:

```rust
use tutti_ipc_channel::{SendError, channel};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (mut sender, _receiver, child_end) = channel(1024)?;
    drop(child_end); // no child takes its end

    assert!(matches!(sender.send(b"hello"), Err(SendError::Disconnected)));
    Ok(())
}
```

It runs on Linux, macOS 15 and later, and Windows, and needs Rust 1.100 or later. `cargo doc --open -p tutti-ipc-channel` shows how to connect a child process. The crate is part of [tutti-ipc](../..).

## License

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or [MIT license](../../LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
