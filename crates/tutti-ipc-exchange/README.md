# tutti-ipc-exchange

[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](../../Cargo.toml)

Send a request to another process and get a reply, waiting no longer than you choose.

A program may run a plugin that might crash in a second process. Its audio thread has to hand that process a block of audio and get the result back, and it cannot wait for long.

- Ask from either side: the program or the process it started.
- Give up at a deadline, even if the other process has crashed.
- Send and receive without allocating or locking.
- Replace a process that died, and carry on.

## Example

```toml
[dependencies]
tutti-ipc-exchange = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

Both ends are in one process here:

```rust
use tutti_ipc_exchange::{Layout, channel};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Requests and replies of up to 16 bytes, with room for 8 of them.
    let (mut requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;

    // The asking side sends a request.
    let seq = requester.send(b"hello")?;

    // The answering side takes it and replies.
    let mut request = [0; 16];
    let received = responder.try_recv(&mut request)?;
    responder.reply(received.seq, &request[..received.len].to_ascii_uppercase())?;

    // The asking side reads the reply.
    let mut reply = [0; 16];
    let len = requester.try_recv(seq, &mut reply)?;
    assert_eq!(&reply[..len], b"HELLO");
    Ok(())
}
```

It runs on Linux, macOS 15 and later, and Windows, and needs Rust 1.100 or later. `cargo doc --open -p tutti-ipc-exchange` shows how to connect two processes. The crate is part of [tutti-ipc](../..).

## License

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or [MIT license](../../LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
