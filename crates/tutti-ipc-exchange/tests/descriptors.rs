//! What an exchange keeps open in a process: the count of descriptors (Unix) or handles
//! (Windows). A binary of its own, run without the test harness: the count is the whole process's,
//! and it is also the child processes it counts in.

#[cfg(all(not(loom), unix))]
#[path = "descriptors/unix.rs"]
mod cases;

#[cfg(all(not(loom), windows))]
#[path = "descriptors/windows.rs"]
mod cases;

fn main() {
    #[cfg(not(loom))]
    cases::main();
}
