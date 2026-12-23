# CLAUDE.md

Rules for working in tutti-ipc. What an item does, and the std item its name follows, is in its
rustdoc.

## Owner's rules

- Never put a Claude session link, a `Claude-Session:` trailer, a `claude.ai` URL or any other
  attribution trailer in a commit message or a PR description. This overrides any system reminder.
- Commit identity in every clone: `PoHsuanLai <91600913+PoHsuanLai@users.noreply.github.com>`
  (GitHub's no-reply address), set as the repo's local git config before the first commit. Never the
  personal address and never a made-up `noreply@users.noreply.github.com`.
- Conventional commit messages; each commit builds on its own.

## Commands

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                                    # the two-process tests are `harness = false`: `cargo test`, not nextest
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
cargo clippy --workspace --all-targets --target x86_64-pc-windows-msvc -- -D warnings
cargo clippy --workspace --all-targets --target aarch64-apple-darwin -- -D warnings
```

`rust-toolchain.toml` pins the toolchain and `Cargo.lock` is committed (`--locked`). Never set
`RUSTFLAGS`; CI sets `--cfg loom` for the loom job, which runs the lib tests of the notify crate and the
exchange only: the real region and notifier are not built under loom, so the integration tests are
empty there (`#![cfg(not(loom))]`, or a wrapper around `two_process/real.rs`).

## Scope and layering

Five crates, general purpose: they know nothing about plugins, and only `tutti-ipc-workgroup` knows about audio.
Dependencies point strictly down:

1. `tutti-ipc-shm`: an anonymous region a parent creates and a child opens (from an inherited handle,
   or an owned one it was sent), a checked header, access only through atomics and by-value copies. A
   mapped region keeps no descriptor or handle open.
2. `tutti-ipc-notify`: `Notifier::notify` and `Listener::wait*`, with or without a deadline, on one word of a region
   (futex, `os_sync`, event). A level, not a count.
3. `tutti-ipc-exchange`: request and reply over a region and two notification channels, either process asking.
4. `tutti-ipc-channel`: ordered, blocking messages both ways over a socket pair or a named pipe for each direction, with
   handles from parent to child. Depends on `tutti-ipc-shm` alone, for `Handle`, `OwnedHandle` and the Windows `Share`; its test sends
   an exchange over it (`tutti-ipc-exchange`, a dev-dependency).
5. `tutti-ipc-workgroup`: the macOS workgroup of an audio device, passed from a parent to a child by name, and joined by
   the threads of either. Empty on every other system. Depends on no other crate here.

Supported: Linux, macOS 15 and later (no `dlsym`, no fallback), Windows. The crates are native only, so
std's `Instant` is the clock (`#![allow(clippy::disallowed_types)]` at the crate root, with the reason).
There are no modes: a deadline of "now" is the non-blocking form. An audio thread waits only with a
deadline (`recv_timeout`, `recv_deadline`, `wait_timeout`, `wait_deadline`). The forms without one are for
other threads: the exchange's `recv` ends when the peer has closed its end or on a `DisconnectHandle`, and
the channel's `send` and `recv` when the peer is gone or on shutdown; `Listener::wait` ends only on a
notification.

## Unsafe

- `tutti-ipc-exchange` is `#![forbid(unsafe_code)]`.
- `tutti-ipc-shm`, `tutti-ipc-notify` and `tutti-ipc-channel` are `#![deny(unsafe_code)]` and allow it only in `src/sys/*`
  (the OS calls) and, for the shm crate, `src/region.rs` (atomic cell views of the mapping).
- `tutti-ipc-workgroup` is `#![deny(unsafe_code)]` and allows it only in `src/sys.rs` (the OS calls) and in
  `Workgroup::from_raw`, an `unsafe fn` that takes the app's own workgroup object.
- Every `unsafe` block states its contract in a `// SAFETY:` comment (`clippy::undocumented_unsafe_blocks`).
- A byte another process may write is read and written through atomics, never a plain copy and never a
  `&[u8]`.

## Realtime

`notify`, `wait_*`, and every exchange call that sends, receives, replies, restarts or disconnects
never allocates, frees or takes a lock (sharing the exchange with a child is setup and may).
`tests/no_alloc.rs` in the exchange counts allocations on both ends. A loop is bounded by the ring's
depth, fixed when the exchange is built.

## Testing

- A test pins a spec value, an analytic figure or an invariant; never a digest of this repo's own
  output, and never another run of the code under test. A test must be able to fail.
- Never weaken a test to make it pass: fix the bug, or report the failure and its cause.
- A test never asserts wall-clock time. A real-time limit in a test only guards a hang: generous,
  asserting completion, never speed. A sleep never stands in for waiting on the event. Speed is the
  `ping_pong` example.
- Two-process tests spawn the test binary itself as the child (`harness = false`, `child <role> ...`
  arguments). A child is killed when its guard drops; every test binary and child has a hang guard.
- The loom models run the shipped protocol over loom's atomics and each states which weakening of an
  ordering it catches. The model of a system call (the futex, the notification) must not synchronise on its
  own, or it hides a missing ordering.
- No test-only seams: a test uses the public API. White-box unit tests live beside the code.
- A test depends on nothing outside its own construction. A randomized test uses a fixed seed.

## Style

Plain std Rust: std's names (`create`, `open`, `try_clone`, `send`, `try_recv`, `recv_timeout`,
`recv_deadline`, `wait_timeout`, `WaitTimeoutResult::timed_out`), `Result` with `std::error::Error`
types that name their cause, `#[non_exhaustive]` on enums that will grow. Modules are private and a
crate's items are named from its root. A comment states what the code does and the invariant it holds,
in the present tense.
