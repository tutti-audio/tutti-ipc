# tutti-ipc

[![CI](https://github.com/tutti-audio/tutti-ipc/actions/workflows/ci.yml/badge.svg)](https://github.com/tutti-audio/tutti-ipc/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

Let a Rust program talk to a process it started, without ever waiting longer than you choose.

A music program may load a plugin that can crash. To keep the crash from taking the program down, it runs the plugin in a second process. The two then have to pass audio back and forth, and the program's audio thread cannot wait for long.

- A *process* is a running program with memory of its own.
- *Shared memory* is a block of memory that two processes can both read and write.
- A *handle* (a *file descriptor* on Unix) is the system's token for an open object, such as that block.
- A *deadline* is the moment at which a wait gives up.

With these crates you can:

- Share memory with a child process.
- Wake the other process when there is something new.
- Send a request and get a reply by a deadline, even if the other process has crashed.
- Send ordered messages for the work that may take its time.

## Example

```toml
[dependencies]
tutti-ipc-exchange = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

A request and its reply. Both ends are in one process here; the [crate](crates/tutti-ipc-exchange) shows how to connect two.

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

## The crates

| Looking for | Use |
|---|---|
| A request and a reply with a deadline, from an audio thread too | [`tutti-ipc-exchange`](crates/tutti-ipc-exchange) |
| Messages that all arrive, in order, and may take their time | [`tutti-ipc-channel`](crates/tutti-ipc-channel) |
| Memory that two processes can both read and write | [`tutti-ipc-shm`](crates/tutti-ipc-shm) |
| Waking a waiting process | [`tutti-ipc-notify`](crates/tutti-ipc-notify) |
| On macOS, scheduling the second process's audio threads with yours | [`tutti-ipc-workgroup`](crates/tutti-ipc-workgroup) |

The crates know nothing about plugins, and only the last one knows about audio.

## Good to know

They run on Linux, macOS 15 and later, and Windows, and need Rust 1.100 or later. The workgroup crate does nothing outside macOS. The crates are not on crates.io yet. `cargo doc --open` in a clone shows the documentation. To work on this repository, see [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
