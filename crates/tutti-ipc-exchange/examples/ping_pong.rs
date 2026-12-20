//! Round trips between two threads, as a rough benchmark: `cargo run --release --example ping_pong`.
//! It prints what it measured and asserts nothing; speed is not a test.

use std::thread;
use std::time::{Duration, Instant};

use tutti_ipc_exchange::{Layout, channel};

const ROUNDS: u32 = 100_000;
const GUARD: Duration = Duration::from_secs(60);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (mut requester, mut responder) = channel(Layout::new(64, 64, 8)?)?;
    let server = thread::spawn(move || {
        let mut buf = [0; 64];
        while let Ok(request) = responder.recv_timeout(GUARD, &mut buf) {
            if responder.reply(request.seq, &buf[..request.len]).is_err() {
                break;
            }
        }
    });
    let mut reply = [0; 64];
    let mut slowest = Duration::ZERO;
    let start = Instant::now();
    for i in 0..ROUNDS {
        let sent = Instant::now();
        let seq = requester.send(&[i as u8; 64])?;
        requester.recv_timeout(seq, GUARD, &mut reply)?;
        slowest = slowest.max(sent.elapsed());
    }
    let total = start.elapsed();
    println!(
        "{ROUNDS} round trips in {total:?}: {:?} each on average, {slowest:?} at worst",
        total / ROUNDS
    );
    drop(requester);
    server.join().unwrap();
    Ok(())
}
