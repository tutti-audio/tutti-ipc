# tutti-ipc-shm

[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](../../Cargo.toml)

Memory that two processes can both read and write, for Rust programs.

A process is a running program with memory of its own. To exchange data with a second process, such as one that runs a plugin that might crash, you give both of them the same block of *shared memory*.

- Create a block of memory, and give it to a process you start or one already running.
- Check that both sides expect the same layout before either uses it.
- Read and write it safely while the other side writes.

## Example

```toml
[dependencies]
tutti-ipc-shm = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

Both ends are in one process here; a second process opens the region the same way:

```rust
use std::sync::atomic::Ordering;
use tutti_ipc_shm::{Format, Region};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let format = Format { magic: *b"my-app!!", version: 1, layout: 0 };
    let (mine, handle) = Region::create(4096, &format)?;
    let theirs = Region::open_owned(handle.into(), &format)?;

    mine.atomic_u64(0)?.store(440, Ordering::Release);
    assert_eq!(theirs.atomic_u64(0)?.load(Ordering::Acquire), 440);
    Ok(())
}
```

It runs on Linux, macOS 15 and later, and Windows, and needs Rust 1.100 or later. `cargo doc --open -p tutti-ipc-shm` shows how to share a region with a child process. The crate is part of [tutti-ipc](../..).

## License

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or [MIT license](../../LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
