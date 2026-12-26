//! Measures how long a request and its reply take between two threads, as a rough benchmark.
//!
//! Run it with `cargo run --release --example ping_pong -- [spin_us] [answer_after_us]`.
//!
//! `spin_us` is the requester's [`set_spin`](tutti_ipc_exchange::Requester::set_spin), and
//! `answer_after_us` how long the responder works (busy) before it replies; both are 0 by default.
//! It prints what it measured and asserts nothing; speed is not a test.

use std::thread;
use std::time::{Duration, Instant};

use tutti_ipc_exchange::{Layout, channel};

const ROUNDS: usize = 100_000;
const GUARD: Duration = Duration::from_secs(60);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut micros = || -> Result<Duration, std::num::ParseIntError> {
        let micros = args.next().map_or(Ok(0), |arg| arg.parse())?;
        Ok(Duration::from_micros(micros))
    };
    let (spin, work) = (micros()?, micros()?);
    let (mut requester, mut responder) = channel(Layout::new(64, 64, 8)?)?;
    requester.set_spin(spin);
    let server = thread::spawn(move || {
        let mut buf = [0; 64];
        while let Ok(request) = responder.recv_timeout(GUARD, &mut buf) {
            let taken = Instant::now();
            while taken.elapsed() < work {
                std::hint::spin_loop();
            }
            if responder.reply(request.seq, &buf[..request.len]).is_err() {
                break;
            }
        }
    });
    let mut reply = [0; 64];
    let mut times = Vec::with_capacity(ROUNDS);
    for i in 0..ROUNDS {
        let sent = Instant::now();
        let seq = requester.send(&[i as u8; 64])?;
        requester.recv_timeout(seq, GUARD, &mut reply)?;
        times.push(sent.elapsed());
    }
    times.sort_unstable();
    println!(
        "spin {spin:?}, answer after {work:?}: median {:?}, 99% {:?}, worst {:?}",
        times[ROUNDS / 2],
        times[ROUNDS * 99 / 100],
        times[ROUNDS - 1]
    );
    drop(requester);
    server.join().unwrap();
    Ok(())
}
