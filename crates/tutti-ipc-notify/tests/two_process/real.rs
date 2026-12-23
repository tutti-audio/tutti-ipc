use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tutti_ipc_notify::{Listener, Notifier, channel};
use tutti_ipc_shm::{Format, Handle, Region, RegionHandle, Share};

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
#[cfg(unix)]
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
    memory: RegionHandle,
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
    let (region, memory) = Region::create(256, &FORMAT).unwrap();
    let (to_child, child_listens) = channel(region.atomic_u32(WORD_A).unwrap()).unwrap();
    let (child_notifies, from_child) = channel(region.atomic_u32(WORD_B).unwrap()).unwrap();
    Pair {
        region,
        memory,
        to_child,
        from_child,
        child_listens,
        child_notifies,
    }
}

/// Spawns this binary as the child `name` and sends it, as a line on its standard input, the
/// handles of the region and of the two ends it holds (`-` for an end that needs none).
fn spawn_child(pair: &Pair, name: &str) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.arg("child").arg(name).stdin(Stdio::piped());
    let region = pair.memory.share_with(&mut command).unwrap();
    let a = pair.child_listens.share().unwrap();
    let b = pair.child_notifies.share().unwrap();
    let mut child = Kill(command.spawn().unwrap());
    let end = |share: Option<Share>| {
        share
            .map(|share| share.handle(&child.0).unwrap().to_string())
            .unwrap_or_else(|| "-".to_owned())
    };
    let line = format!("{} {} {}", region.handle(&child.0).unwrap(), end(a), end(b));
    writeln!(child.0.stdin.as_mut().unwrap(), "{line}").unwrap();
    child
}

fn open_here() -> Ends {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    let parts: Vec<&str> = line.split_whitespace().collect();
    let end = |text: &str| (text != "-").then(|| text.parse::<Handle>().unwrap());
    let region = Region::open(parts[0].parse().unwrap(), &FORMAT).unwrap();
    let listens = Listener::open(region.atomic_u32(WORD_A).unwrap(), end(parts[1])).unwrap();
    let notifies = Notifier::open(region.atomic_u32(WORD_B).unwrap(), end(parts[2])).unwrap();
    // Windows: opening takes the handle, so its number names nothing to open a second time.
    if cfg!(windows) {
        assert!(Listener::open(region.atomic_u32(WORD_A).unwrap(), end(parts[1])).is_err());
        assert!(Notifier::open(region.atomic_u32(WORD_B).unwrap(), end(parts[2])).is_err());
    }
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
    let mut ends = open_here();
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
    let mut pair = pair();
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
    let mut pair = pair();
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
/// Unix only: it opens the notifier in this process, with no handle to give.
#[cfg(unix)]
fn a_notification_through_another_mapping_wakes_a_parked_waiter() {
    let mut pair = pair();
    let other = Region::open_owned(pair.memory.try_clone_to_owned().unwrap(), &FORMAT).unwrap();
    let notifier = Notifier::open(other.atomic_u32(WORD_A).unwrap(), None).unwrap();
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
    #[allow(unused_mut)]
    let mut tests: Vec<(&str, fn())> = vec![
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
    ];
    #[cfg(unix)]
    tests.push((
        "a_notification_through_another_mapping_wakes_a_parked_waiter",
        a_notification_through_another_mapping_wakes_a_parked_waiter,
    ));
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
