# tutti-ipc-workgroup

[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](../../Cargo.toml)

On macOS, let a second process's audio threads keep time with your audio device.

A program may run a plugin that might crash in a second process. macOS may run that process's threads late unless they join the program's *audio workgroup*, the set of threads that work on the same sound.

- Take the workgroup of an audio device.
- Send its name to another process.
- Have that process's threads join it.

## Example

```toml
[dependencies]
tutti-ipc-workgroup = { git = "https://github.com/tutti-audio/tutti-ipc" }
```

The child process runs this with the name its parent sent:

```rust,no_run
fn join_and_work(name: &str) -> std::io::Result<()> {
    let workgroup = tutti_ipc_workgroup::Workgroup::open(name)?;
    let joined = workgroup.join()?;
    // ... make sound ...
    drop(joined);
    Ok(())
}

fn main() {}
```

It is for macOS 15 and later and is empty on other systems. It needs Rust 1.100 or later. `cargo doc --open -p tutti-ipc-workgroup --target aarch64-apple-darwin` shows the parent's side. The crate is part of [tutti-ipc](../..).

## License

Licensed under either of [Apache License, Version 2.0](../../LICENSE-APACHE) or [MIT license](../../LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in these crates by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
