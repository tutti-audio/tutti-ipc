# tutti-ipc

[![CI](https://github.com/tutti-audio/tutti-ipc/actions/workflows/ci.yml/badge.svg)](https://github.com/tutti-audio/tutti-ipc/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

Shared memory between a parent and a child process, a notification that wakes the other side, and a
request and reply with a deadline built on both, and a channel of ordered messages for everything
that may block. Linux, macOS 15 and later, and Windows. The crates know nothing about plugins, and
all but the macOS workgroup one nothing about audio; the first three are meant for code that must
not wait longer than a deadline, such as an audio callback talking to another process.

| Crate | What it is |
|---|---|
| [`tutti-ipc-shm`](crates/tutti-ipc-shm) | `Region`: an anonymous region the parent creates and hands to a child by descriptor inheritance (Unix) or duplication into the child (Windows) (sealed `memfd`, an unlinked POSIX shm object, an unnamed pagefile section), a checked header, access through atomics and by-value copies. |
| [`tutti-ipc-notify`](crates/tutti-ipc-notify) | `Notifier` and `Listener`: `notify` and `wait`/`wait_timeout`/`wait_deadline` on a word of a region (futex, `os_sync_wait_on_address`, an event). A flag, not a queue, like `tutti-rt-notify`: two notifications before a wait are one wake. No allocation, no lock. |
| [`tutti-ipc-exchange`](crates/tutti-ipc-exchange) | `Requester` and `Responder`: `send`, `try_recv`, `recv`, `recv_timeout`, `recv_deadline`, either process asking, over a ring of slots with wrapping sequence numbers, late replies counted, a responder that moved on answered at once, and a restart epoch. |
| [`tutti-ipc-channel`](crates/tutti-ipc-channel) | `channel` and `open`: ordered messages both ways between a parent and its child, blocking `send` and `recv`, a longest message set by the receiver, handles from parent to child (two socket pairs with `SCM_RIGHTS`; two named pipes with `DuplicateHandle`). |
| [`tutti-ipc-workgroup`](crates/tutti-ipc-workgroup) | `Workgroup` (macOS only): a child's threads join the workgroup of its parent's audio device, so that macOS schedules them with the device's own thread. |

```rust
use std::time::Duration;
use tutti_ipc_exchange::{Layout, channel};

// Both ends in one process, as `mpsc::channel` makes a channel.
let (mut requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;

let seq = requester.send(b"hello")?;                       // a request for the responder
// ... the responder takes it with `recv_timeout` and answers with `reply` ...
let mut reply = [0; 16];
match requester.recv_timeout(seq, Duration::from_millis(5), &mut reply) {
    Ok(n) => println!("{:?}", &reply[..n]),
    Err(late) => println!("no reply in time: {late}"),    // Timeout, Skipped or Disconnected
}
```

For two processes, make the exchange with `let (requester, peer) = Requester::create(layout)?`, call
`peer.share_with(&mut command)?` before the spawn and `share.handles(&child)?` after it, send the
child `handles.to_string()` (a line on its standard input, say), and open the other end there with
`Responder::open(line.trim().parse()?, layout)`. Then drop `peer`: neither process keeps a file
descriptor for the exchange (Linux and macOS; the exchange's crate docs say what Windows keeps).

A child that is already running is sent `Vec::<OwnedHandle>::from(peer)` in a message instead
(`SCM_RIGHTS` on Unix, `DuplicateHandle` on Windows) and calls `Responder::open_owned`, which leaves
nothing open once the responder is dropped. The thread that sees a child exit ends the requester's
waits with `requester.disconnect_handle()`.

For a child that asks and a parent that answers, the parent makes `Responder::create` and shares it
the same way from the `peer` it returns, and the child opens `Requester::open` (or `open_owned`). `recv` waits with no
deadline; a `disconnect_handle()` on either end stops it when the thread that sees the other process
exit calls it.

## Licence

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
