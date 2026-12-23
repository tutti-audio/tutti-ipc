use std::ffi::{CStr, c_char, c_void};
use std::io::ErrorKind;
use std::process::Command;
use std::ptr::{self, NonNull};
use std::thread;
use std::time::Duration;

use tutti_ipc_workgroup::Workgroup;

/// `EALREADY`: the thread is in a workgroup.
const EALREADY: i32 = 37;
/// `OS_CLOCK_MACH_ABSOLUTE_TIME`.
const MACH_ABSOLUTE_TIME: u32 = 32;

#[link(name = "AudioToolbox", kind = "framework")]
unsafe extern "C" {
    fn AudioWorkIntervalCreate(name: *const c_char, clock: u32, attr: *mut c_void) -> *mut c_void;
}

pub(crate) fn main() {
    // A hang guard: generous, only for a test that would otherwise never end.
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(60));
        eprintln!("hang guard: no test or child takes 60 s");
        std::process::exit(2);
    });
    let args: Vec<String> = std::env::args().collect();
    if let [_, child, name] = &args[..]
        && child == "child"
    {
        return joins_and_leaves(&Workgroup::open(name).expect("opened by its name"));
    }
    a_thread_joins_and_leaves();
    a_child_joins_its_parents_workgroup();
    a_workgroup_has_one_name();
    a_name_nobody_registered_is_an_error();
    a_name_with_a_nul_is_an_error();
    no_device_is_an_error();
    println!("two_process: ok");
}

fn workgroup() -> Workgroup {
    const NAME: &CStr = c"tutti-ipc-workgroup test";
    // SAFETY: a NUL-terminated name, a clock of `os/clock.h` and no attributes.
    let object =
        unsafe { AudioWorkIntervalCreate(NAME.as_ptr(), MACH_ABSOLUTE_TIME, ptr::null_mut()) };
    let object = NonNull::new(object).expect("the system makes a workgroup");
    // SAFETY: a new workgroup, whose one reference the call returned.
    unsafe { Workgroup::from_raw(object) }
}

/// Being in a workgroup shows by the refusal of another join, and being out of it by the next one's success.
fn joins_and_leaves(workgroup: &Workgroup) {
    let joined = workgroup.join().expect("the first join");
    let again = workgroup.join().expect_err("the thread is in it");
    assert_eq!(again.raw_os_error(), Some(EALREADY), "{again}");
    drop(joined);
    drop(workgroup.join().expect("the thread left"));
}

fn a_thread_joins_and_leaves() {
    joins_and_leaves(&workgroup());
}

fn a_child_joins_its_parents_workgroup() {
    let workgroup = workgroup();
    let program = std::env::current_exe().expect("this program");
    let status = Command::new(program)
        .args(["child", workgroup.name().expect("a name")])
        .status()
        .expect("the child ran");
    assert!(status.success(), "{status}");
}

fn a_workgroup_has_one_name() {
    let workgroup = workgroup();
    let name = workgroup.name().expect("a name");
    assert_eq!(workgroup.clone().name().expect("a name"), name);
    assert_ne!(self::workgroup().name().expect("a name"), name);
}

fn a_name_nobody_registered_is_an_error() {
    let error = Workgroup::open("tutti-ipc-workgroup.nobody").expect_err("no such name");
    assert!(error.to_string().contains("look up"), "{error}");
}

fn a_name_with_a_nul_is_an_error() {
    let error = Workgroup::open("a\0b").expect_err("not a name");
    assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error}");
}

fn no_device_is_an_error() {
    // `kAudioObjectUnknown`, the id of no object.
    let error = Workgroup::of_device(0).expect_err("no device");
    assert!(error.to_string().contains("device 0"), "{error}");
}
