//! A parent's workgroup in a child process. The test binary is its own child: `two_process child <name>`.
//!
//! The workgroup is one the system makes for the test (`AudioWorkIntervalCreate`), so no audio device is needed.

#[cfg(target_os = "macos")]
mod macos;

fn main() {
    #[cfg(target_os = "macos")]
    macos::main();
}
