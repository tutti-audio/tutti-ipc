# Contributing to tutti-ipc

The rules for code, `unsafe`, real-time safety and tests are in [CLAUDE.md](CLAUDE.md).

## The crates and their layering

Dependencies point strictly down:

1. `tutti-ipc-shm`: the shared memory region, its header and the handing of it to a child.
2. `tutti-ipc-notify`: notify and wait on one word of a region. It depends on shm.
3. `tutti-ipc-exchange`: request and reply over a region and two notification channels. It depends
   on shm and notify.
4. `tutti-ipc-channel`: ordered messages over a socket pair or named pipes. It depends on shm alone;
   its tests send an exchange over it.
5. `tutti-ipc-workgroup`: the macOS audio workgroup across processes. It depends on no other crate
   here.

The crates are general purpose: they know nothing about plugins, and only the workgroup crate knows
about audio.

## Checks

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
cargo deny check
```

CI also runs clippy for the two other systems:

```bash
cargo clippy --workspace --all-targets --locked --target aarch64-apple-darwin -- -D warnings
cargo clippy --workspace --all-targets --locked --target x86_64-pc-windows-msvc -- -D warnings
```

The tests run on Linux (x86_64 and AArch64), macOS and Windows.

## Tests

The two-process tests spawn their own test binary as the child, so they are `harness = false` and
run with `cargo test`.

The word protocol of the notification (`protocol.rs`) is the same on every system. It and the
exchange's slot protocol are checked with the loom model checker over the shipped code. CI builds
them with `--cfg loom` and runs the library tests of those two crates.

The examples in each crate's README are doctests. The ones of the workgroup crate compile on macOS
only. The repository README's example is the one in `crates/tutti-ipc-exchange/README.md`; its
`[dependencies]` block is not checked. `examples/ping_pong.rs` in the exchange measures round trips
and asserts nothing.

## Releasing

All crates share one version. `.github/workflows/release.yml` publishes with release-plz once the
repository variable `RELEASE_ENABLED` is set.
