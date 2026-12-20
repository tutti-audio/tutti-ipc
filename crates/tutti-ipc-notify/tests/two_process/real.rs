use std::process::{Child, Command};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tutti_ipc_notify::{Listener, Notifier, channel};
use tutti_ipc_shm::{Format, Handle, Region};

const FORMAT: Format = Format {
    magic: *b"notifies",
    version: 1,
    layout: 0,
};
/// Channel A (the parent notifies, the child waits) and channel B (the child notifies, the parent
/// waits) each have a word alone on a cache line; the counter follows.
const WORD_A: usize = 0;
const WORD_B: usize = 64;
const COUNTER: usize = 128;
const ROUNDS: u64 = 20_000;
/// Waits that must end because of a notification give the system this long to deliver it: a hang guard.
const GUARD: Duration = Duration::from_secs(60);
/// The notification word's value while its waiter is asleep (`protocol::PARKED`).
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

/// The parent's side: its two ends, and the two it gives to the child.
struct Pair {
    region: Region,
    to_child: Notifier,
    from_child: Listener,
    child_listens: Listener,
    child_notifies: Notifier,
}

/// The child's side.
struct Ends {
    region: Region,
    listens: Listener,
    notifies: Notifier,
}

fn pair() -> Pair {
    let region = Region::create(256, &FORMAT).unwrap();
    let (to_child, child_listens) = channel(region.atomic_u32(WORD_A).unwrap()).unwrap();
    let (child_notifies, from_child) = channel(region.atomic_u32(WORD_B).unwrap()).unwrap();
    Pair {
        region,
        to_child,
        from_child,
        child_listens,
        child_notifies,
    }
}

fn spawn_child(pair: &Pair, name: &str) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    let region = pair.region.share_with(&mut command).unwrap();
    let a = pair.child_listens.share_with(&mut command).unwrap();
    let b = pair.child_notifies.share_with(&mut command).unwrap();
    command.arg("child").arg(name);
    command.args([region.to_string(), a.to_string(), b.to_string()]);
    Kill(command.spawn().unwrap())
}

fn open_here(args: &[String]) -> Ends {
    let handle = |i: usize| args[i].parse::<Handle>().unwrap();
    let region = Region::open(handle(3), &FORMAT).unwrap();
    let listens = Listener::open(region.atomic_u32(WORD_A).unwrap(), handle(4)).unwrap();
    let notifies = Notifier::open(region.atomic_u32(WORD_B).unwrap(), handle(5)).unwrap();
    Ends {
        region,
        listens,
        notifies,
    }
}

fn deadline() -> Instant {
    Instant::now() + GUARD
}

// ---- the children ----

fn child(args: &[String]) -> i32 {
    guard(120);
    let ends = open_here(args);
    match args[2].as_str() {
        // Wait for A, add one to the counter, notify B: the reply to every request.
        "echo" => {
            let counter = ends.region.atomic_u64(COUNTER).unwrap();
            for _ in 0..ROUNDS {
                if ends.listens.wait_deadline(deadline()).timed_out() {
                    return 1;
                }
                counter.fetch_add(1, Ordering::AcqRel);
                ends.notifies.notify();
            }
            0
        }
        // Two notifications were made before this process started waiting: one wake, then nothing.
        "level" => {
            let first = ends.listens.wait_timeout(Duration::ZERO).timed_out();
            let second = ends.listens.wait_timeout(Duration::ZERO).timed_out();
            i32::from(first || !second)
        }
        // Say "waiting", then wait for a notification that never comes: the parent kills this process.
        "wait-forever" => {
            ends.notifies.notify();
            let _ = ends.listens.wait_timeout(Duration::from_secs(100));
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
        pair.to_child.notify();
        assert!(
            !pair.from_child.wait_deadline(deadline()).timed_out(),
            "round {round}"
        );
        // The child's write before its notification is visible after the wake.
        assert_eq!(counter.load(Ordering::Acquire), round);
    }
    assert!(child.0.wait().unwrap().success());
}

fn notifications_made_before_the_wait_are_one_wake() {
    let pair = pair();
    pair.to_child.notify();
    pair.to_child.notify();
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
        !pair.from_child.wait_deadline(deadline()).timed_out(),
        "the child said it is waiting"
    );
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    // Notifying a dead peer returns, and waiting on it ends at the deadline.
    pair.to_child.notify();
    pair.to_child.notify();
    assert!(pair.from_child.wait_timeout(Duration::from_millis(50)).timed_out());
}

/// The sleeper and the notifier map the region at different addresses: the wake must find
/// the sleeper by what is behind the page, not by the address (a private futex would lose it).
fn a_notification_through_another_mapping_wakes_a_parked_waiter() {
    let pair = pair();
    let mut command = Command::new("unused");
    let region_handle = pair.region.share_with(&mut command).unwrap();
    let other = Region::open(region_handle, &FORMAT).unwrap();
    let notifier = Notifier::open(
        other.atomic_u32(WORD_A).unwrap(),
        pair.to_child.share_with(&mut command).unwrap(),
    )
    .unwrap();
    let word = pair.region.atomic_u32(WORD_A).unwrap();
    let thread = std::thread::spawn(move || {
        // Notify only once the waiter has announced it is parked, so the notification must wake a sleeper.
        let started = Instant::now();
        while word.load(Ordering::Acquire) != PARKED {
            assert!(started.elapsed() < GUARD, "the waiter never parked");
            std::thread::yield_now();
        }
        notifier.notify();
    });
    assert!(!pair.child_listens.wait_deadline(deadline()).timed_out());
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
            "notifications_made_before_the_wait_are_one_wake",
            notifications_made_before_the_wait_are_one_wake,
        ),
        (
            "a_killed_child_does_not_hang_the_parent",
            a_killed_child_does_not_hang_the_parent,
        ),
        (
            "a_notification_through_another_mapping_wakes_a_parked_waiter",
            a_notification_through_another_mapping_wakes_a_parked_waiter,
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
