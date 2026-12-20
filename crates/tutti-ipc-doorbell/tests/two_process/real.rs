use std::process::{Child, Command};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tutti_ipc_doorbell::Doorbell;
use tutti_ipc_shm::{Format, Handle, Region};

const FORMAT: Format = Format {
    magic: *b"bellsbin",
    version: 1,
    layout: 0,
};
/// Bell A (parent rings, child waits) and bell B (child rings, parent waits) each sit alone on a
/// cache line; the counter follows.
const BELL_A: usize = 0;
const BELL_B: usize = 64;
const COUNTER: usize = 128;
const ROUNDS: u64 = 20_000;
/// Waits that must end because of a ring give the system this long to deliver it: a hang guard.
const GUARD: Duration = Duration::from_secs(60);
/// The doorbell word's value while its waiter is asleep (`protocol::PARKED`).
const PARKED: u32 = 2;

fn guard(seconds: u64) {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(seconds));
        eprintln!("hang guard: no test or child takes {seconds} s");
        std::process::exit(2);
    });
}

/// A child that is killed when the guard drops, so a failed test leaves nothing running.
struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Pair {
    region: Region,
    a: Doorbell,
    b: Doorbell,
}

fn pair() -> Pair {
    let region = Region::create(256, &FORMAT).unwrap();
    let a = Doorbell::create(region.atomic_u32(BELL_A).unwrap()).unwrap();
    let b = Doorbell::create(region.atomic_u32(BELL_B).unwrap()).unwrap();
    Pair { region, a, b }
}

fn spawn_child(pair: &Pair, name: &str) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    let region = pair.region.share_with(&mut command).unwrap();
    let a = pair.a.share_with(&mut command).unwrap();
    let b = pair.b.share_with(&mut command).unwrap();
    command.arg("child").arg(name);
    command.args([region.to_string(), a.to_string(), b.to_string()]);
    Kill(command.spawn().unwrap())
}

fn open_here(args: &[String]) -> Pair {
    let handle = |i: usize| args[i].parse::<Handle>().unwrap();
    let region = Region::open(handle(3), &FORMAT).unwrap();
    let a = Doorbell::open(region.atomic_u32(BELL_A).unwrap(), handle(4)).unwrap();
    let b = Doorbell::open(region.atomic_u32(BELL_B).unwrap(), handle(5)).unwrap();
    Pair { region, a, b }
}

fn deadline() -> Instant {
    Instant::now() + GUARD
}

// ---- the children ----

fn child(args: &[String]) -> i32 {
    guard(120);
    let pair = open_here(args);
    match args[2].as_str() {
        // Wait for A, add one to the counter, ring B: the reply to every request.
        "echo" => {
            let counter = pair.region.atomic_u64(COUNTER).unwrap();
            for _ in 0..ROUNDS {
                if pair.a.wait_deadline(deadline()).timed_out() {
                    return 1;
                }
                counter.fetch_add(1, Ordering::AcqRel);
                pair.b.ring();
            }
            0
        }
        // Two rings were made before this process started waiting: one wake, then nothing.
        "level" => {
            let first = pair.a.wait_timeout(Duration::ZERO).timed_out();
            let second = pair.a.wait_timeout(Duration::ZERO).timed_out();
            i32::from(first || !second)
        }
        // Say "waiting", then wait for a ring that never comes: the parent kills this process.
        "wait-forever" => {
            pair.b.ring();
            let _ = pair.a.wait_timeout(Duration::from_secs(100));
            1
        }
        other => panic!("unknown child {other}"),
    }
}

// ---- the tests ----

fn a_round_trip_per_block_across_processes() {
    let pair = pair();
    let mut child = spawn_child(&pair, "echo");
    let counter = pair.region.atomic_u64(COUNTER).unwrap();
    for round in 1..=ROUNDS {
        pair.a.ring();
        assert!(
            !pair.b.wait_deadline(deadline()).timed_out(),
            "round {round}"
        );
        // The child's write before its ring is visible after the wake.
        assert_eq!(counter.load(Ordering::Acquire), round);
    }
    assert!(child.0.wait().unwrap().success());
}

fn rings_made_before_the_wait_are_one_wake() {
    let pair = pair();
    pair.a.ring();
    pair.a.ring();
    let mut child = spawn_child(&pair, "level");
    assert!(
        child.0.wait().unwrap().success(),
        "one wake, then a timeout"
    );
}

fn a_killed_child_does_not_hang_the_parent() {
    let pair = pair();
    let mut child = spawn_child(&pair, "wait-forever");
    assert!(
        !pair.b.wait_deadline(deadline()).timed_out(),
        "the child said it is waiting"
    );
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    // Ringing a dead peer's bell returns, and waiting on it ends at the deadline.
    pair.a.ring();
    pair.a.ring();
    assert!(pair.b.wait_timeout(Duration::from_millis(50)).timed_out());
}

/// The doorbell sleeper and its waker map the region at different addresses: the wake must find
/// the sleeper by what is behind the page, not by the address (a private futex would lose it).
fn a_ring_through_another_mapping_wakes_a_parked_waiter() {
    let pair = pair();
    let mut command = Command::new("unused");
    let region_handle = pair.region.share_with(&mut command).unwrap();
    let other = Region::open(region_handle, &FORMAT).unwrap();
    let ringer = Doorbell::open(
        other.atomic_u32(BELL_A).unwrap(),
        pair.a.share_with(&mut command).unwrap(),
    )
    .unwrap();
    let word = pair.region.atomic_u32(BELL_A).unwrap();
    let thread = std::thread::spawn(move || {
        // Ring only once the waiter has announced it is parked, so the ring must wake a sleeper.
        let started = Instant::now();
        while word.load(Ordering::Acquire) != PARKED {
            assert!(started.elapsed() < GUARD, "the waiter never parked");
            std::thread::yield_now();
        }
        ringer.ring();
    });
    assert!(!pair.a.wait_deadline(deadline()).timed_out());
    thread.join().unwrap();
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("child") {
        std::process::exit(child(&args));
    }
    guard(300);
    let tests: Vec<(&str, fn())> = vec![
        (
            "a_round_trip_per_block_across_processes",
            a_round_trip_per_block_across_processes,
        ),
        (
            "rings_made_before_the_wait_are_one_wake",
            rings_made_before_the_wait_are_one_wake,
        ),
        (
            "a_killed_child_does_not_hang_the_parent",
            a_killed_child_does_not_hang_the_parent,
        ),
        (
            "a_ring_through_another_mapping_wakes_a_parked_waiter",
            a_ring_through_another_mapping_wakes_a_parked_waiter,
        ),
    ];
    let mut failed = 0;
    for (name, test) in tests {
        match std::panic::catch_unwind(test) {
            Ok(()) => println!("test {name} ... ok"),
            Err(_) => {
                println!("test {name} ... FAILED");
                failed += 1;
            }
        }
    }
    std::process::exit(i32::from(failed != 0));
}
