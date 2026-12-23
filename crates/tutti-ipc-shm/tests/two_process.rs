//! Two processes over one region. The test binary is its own child: `two_process child <name> ...`.

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::Duration;

use tutti_ipc_shm::{Format, Handle, OpenError, Region, RegionHandle};

const FORMAT: Format = Format {
    magic: *b"twoproc!",
    version: 1,
    layout: 0xabc,
};
const ROUNDS: u64 = 200_000;

/// A hang guard: generous, only for a test that would otherwise never end.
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

/// Spawns this binary as the child `name`, shares `region` with it and sends it the handle as the
/// first line of its standard input.
fn spawn_child(memory: &RegionHandle, name: &str, extra: &[&str]) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .arg("child")
        .arg(name)
        .args(extra)
        .stdin(Stdio::piped());
    let share = memory.share_with(&mut command).unwrap();
    let mut child = Kill(command.spawn().unwrap());
    let handle = share.handle(&child.0).unwrap();
    writeln!(child.0.stdin.as_mut().unwrap(), "{handle}").unwrap();
    child
}

fn read_line() -> String {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    line
}

fn read_handle() -> Handle {
    read_line().trim().parse().unwrap()
}

// ---- the children ----

fn child(args: &[String]) -> i32 {
    guard(120);
    let handle = read_handle();
    match args[2].as_str() {
        "increment" => {
            let region = Region::open(handle, &FORMAT).unwrap();
            let counter = region.atomic_u64(0).unwrap();
            for _ in 0..ROUNDS {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            0
        }
        "open-expect" => {
            let wanted = match args[3].as_str() {
                "version" => Format {
                    version: 2,
                    ..FORMAT
                },
                "layout" => Format {
                    layout: 1,
                    ..FORMAT
                },
                "magic" => Format {
                    magic: *b"notmine!",
                    ..FORMAT
                },
                other => panic!("unknown mismatch {other}"),
            };
            let error = Region::open(handle, &wanted).unwrap_err();
            let ok = match args[3].as_str() {
                "version" => matches!(error, OpenError::Version { ours: 2, theirs: 1 }),
                "layout" => matches!(
                    error,
                    OpenError::Layout {
                        ours: 1,
                        theirs: 0xabc
                    }
                ),
                _ => matches!(error, OpenError::BadMagic),
            };
            i32::from(!ok)
        }
        "after-parent-dropped" => {
            // Wait for the parent to say its copy is gone, then read what it wrote.
            read_line();
            let region = Region::open(handle, &FORMAT).unwrap();
            let mut got = [0; 8];
            region.read(8, &mut got).unwrap();
            i32::from(&got != b"alive!!!")
        }
        "truncate" => truncate_child(handle),
        other => panic!("unknown child {other}"),
    }
}

/// The child tries to shrink the object it inherited and reports what the OS answered.
#[cfg(unix)]
fn truncate_child(handle: Handle) -> i32 {
    use std::os::fd::BorrowedFd;
    let raw = i32::try_from(handle.get()).unwrap();
    // SAFETY: the descriptor was inherited from the parent and stays open for this call; the
    // test only asks the OS to truncate it.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) };
    let result = rustix::fs::ftruncate(fd, 1);
    let refused = matches!(
        (result, expected_truncate_error()),
        (Err(error), Some(expected)) if error == expected
    );
    let _region = Region::open(handle, &FORMAT).unwrap();
    // Opening takes the inherited descriptor: nothing else in this process opens one meanwhile.
    // SAFETY: as above; a closed number only fails the call.
    let closed = rustix::io::fcntl_getfd(unsafe { BorrowedFd::borrow_raw(raw) })
        == Err(rustix::io::Errno::BADF);
    i32::from(!refused || !closed)
}

#[cfg(target_os = "linux")]
fn expected_truncate_error() -> Option<rustix::io::Errno> {
    // A sealed memfd refuses to shrink with EPERM.
    Some(rustix::io::Errno::PERM)
}

#[cfg(target_os = "macos")]
fn expected_truncate_error() -> Option<rustix::io::Errno> {
    // A POSIX shared memory object is sized once; a second `ftruncate` is refused with EINVAL.
    Some(rustix::io::Errno::INVAL)
}

#[cfg(windows)]
fn truncate_child(_handle: Handle) -> i32 {
    // A section has no size to change: nothing to try.
    0
}

// ---- the tests ----

fn increments_from_two_processes_add_up() {
    let (region, memory) = Region::create(64, &FORMAT).unwrap();
    let mut child = spawn_child(&memory, "increment", &[]);
    let counter = region.atomic_u64(0).unwrap();
    for _ in 0..ROUNDS {
        counter.fetch_add(1, Ordering::Relaxed);
    }
    assert!(child.0.wait().unwrap().success());
    assert_eq!(counter.load(Ordering::Acquire), 2 * ROUNDS);
}

fn a_mismatched_header_is_refused_by_the_child() {
    for kind in ["version", "layout", "magic"] {
        let (_region, memory) = Region::create(64, &FORMAT).unwrap();
        let mut child = spawn_child(&memory, "open-expect", &[kind]);
        assert!(child.0.wait().unwrap().success(), "child refused {kind}");
    }
}

fn the_child_keeps_the_region_when_the_parent_drops_its_copy() {
    let (region, memory) = Region::create(64, &FORMAT).unwrap();
    region.write(8, b"alive!!!").unwrap();
    let mut child = spawn_child(&memory, "after-parent-dropped", &[]);
    drop((region, memory));
    writeln!(child.0.stdin.as_mut().unwrap()).unwrap();
    assert!(child.0.wait().unwrap().success());
}

fn a_peer_cannot_truncate_the_object() {
    let (region, memory) = Region::create(64, &FORMAT).unwrap();
    let mut child = spawn_child(&memory, "truncate", &[]);
    assert!(
        child.0.wait().unwrap().success(),
        "the OS refused the truncate as documented"
    );
    // The region is still whole.
    region.atomic_u64(56).unwrap().store(1, Ordering::Relaxed);
}

/// macOS: what the OS says to a second `ftruncate` of a POSIX shared memory object, on a raw
/// object with no help from the crate. The crate's documentation states this answer.
#[cfg(target_os = "macos")]
fn macos_truncate() {
    use rustix::fs::{Mode, ftruncate};
    use rustix::shm;
    let name = format!("/ti-test-{}", std::process::id());
    let fd = shm::open(
        name.as_str(),
        shm::OFlags::RDWR | shm::OFlags::CREATE | shm::OFlags::EXCL,
        Mode::RUSR | Mode::WUSR,
    )
    .unwrap();
    shm::unlink(name.as_str()).unwrap();
    ftruncate(&fd, 16384).expect("the first ftruncate sizes the object");
    assert_eq!(
        ftruncate(&fd, 4096),
        Err(rustix::io::Errno::INVAL),
        "shrink"
    );
    assert_eq!(ftruncate(&fd, 32768), Err(rustix::io::Errno::INVAL), "grow");
    assert_eq!(
        rustix::fs::fstat(&fd).unwrap().st_size,
        16384,
        "the size did not change"
    );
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
            "increments_from_two_processes_add_up",
            increments_from_two_processes_add_up,
        ),
        (
            "a_mismatched_header_is_refused_by_the_child",
            a_mismatched_header_is_refused_by_the_child,
        ),
        (
            "the_child_keeps_the_region_when_the_parent_drops_its_copy",
            the_child_keeps_the_region_when_the_parent_drops_its_copy,
        ),
        (
            "a_peer_cannot_truncate_the_object",
            a_peer_cannot_truncate_the_object,
        ),
    ];
    #[cfg(target_os = "macos")]
    tests.push(("macos_truncate", macos_truncate));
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
