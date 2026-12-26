//! The system's calls: `os/workgroup.h`, the bootstrap server that finds a port by its name, and
//! Core Audio's workgroup of a device.

#![allow(unsafe_code)]

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::mem;
use std::ptr::{self, NonNull};

use mach2::bootstrap::{bootstrap_look_up, bootstrap_register, bootstrap_strerror};
use mach2::kern_return::{KERN_SUCCESS, kern_return_t};
use mach2::mach_port::mach_port_deallocate;
use mach2::port::{MACH_PORT_NULL, mach_port_t};
use mach2::traps::mach_task_self;
use objc2_core_audio::{
    AudioObjectGetPropertyData, AudioObjectPropertyAddress,
    kAudioDevicePropertyIOThreadOSWorkgroup, kAudioObjectPropertyElementMain,
    kAudioObjectPropertyScopeGlobal,
};

unsafe extern "C" {
    /// The bootstrap server of this process's session.
    static bootstrap_port: mach_port_t;

    fn os_workgroup_copy_port(workgroup: *mut c_void, port: *mut mach_port_t) -> c_int;
    fn os_workgroup_create_with_port(name: *const c_char, port: mach_port_t) -> *mut c_void;
    fn os_workgroup_join(workgroup: *mut c_void, token: *mut JoinToken) -> c_int;
    fn os_workgroup_leave(workgroup: *mut c_void, token: *mut JoinToken);
    fn os_release(object: *mut c_void);
}

/// `os_workgroup_join_token_s`: what the system notes of a join, to undo it by.
#[repr(C)]
pub(crate) struct JoinToken {
    signature: u32,
    opaque: [u8; 36],
}

/// An `os_workgroup_t` this owns a reference to.
pub(crate) struct Workgroup(NonNull<c_void>);

// SAFETY: a workgroup is an object of the system's that any thread may use and release.
unsafe impl Send for Workgroup {}
// SAFETY: as above; every call here takes the object from any number of threads at once.
unsafe impl Sync for Workgroup {}

impl Workgroup {
    /// # Safety
    ///
    /// `object` is a live `os_workgroup_t`, and the caller gives its reference up.
    pub(crate) unsafe fn from_raw(object: NonNull<c_void>) -> Workgroup {
        Workgroup(object)
    }

    pub(crate) fn of_device(device: u32) -> io::Result<Workgroup> {
        let address = AudioObjectPropertyAddress {
            mSelector: kAudioDevicePropertyIOThreadOSWorkgroup,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain,
        };
        let mut object: *mut c_void = ptr::null_mut();
        let mut size = mem::size_of_val(&object) as u32;
        // SAFETY: the address, the size and the pointer are live locals, and the property is one pointer of that size.
        let status = unsafe {
            AudioObjectGetPropertyData(
                device,
                NonNull::from(&address),
                0,
                ptr::null(),
                NonNull::from(&mut size),
                NonNull::from(&mut object).cast(),
            )
        };
        if status != 0 {
            return Err(io::Error::other(format!(
                "Core Audio gave no workgroup of the device {device}: {}",
                four_characters(status)
            )));
        }
        // The caller owns the reference the property gives.
        NonNull::new(object)
            .map(Workgroup)
            .ok_or_else(|| io::Error::other(format!("the device {device} has no workgroup")))
    }

    /// Registers the workgroup's port by `name` with the bootstrap server.
    pub(crate) fn register(&self, name: &str) -> io::Result<()> {
        let name = c_string(name)?;
        let mut port = MACH_PORT_NULL;
        // SAFETY: a live workgroup and a live local to write to.
        let error = unsafe { os_workgroup_copy_port(self.0.as_ptr(), &mut port) };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
        let port = SendRight(port);
        // SAFETY: the process's own bootstrap port, a NUL-terminated name the call only reads, and a send right it
        // copies.
        let result =
            unsafe { bootstrap_register(bootstrap_port, name.as_ptr().cast_mut(), port.0) };
        bootstrap_result("register", result)
    }

    pub(crate) fn look_up(name: &str) -> io::Result<Workgroup> {
        let name = c_string(name)?;
        let mut port = MACH_PORT_NULL;
        // SAFETY: the process's own bootstrap port, a NUL-terminated name and a live local to write to.
        let result = unsafe { bootstrap_look_up(bootstrap_port, name.as_ptr(), &mut port) };
        bootstrap_result("look up", result)?;
        let port = SendRight(port);
        // SAFETY: a NUL-terminated name and a send right this owns; the workgroup takes a reference of its own to it.
        let object = unsafe { os_workgroup_create_with_port(name.as_ptr(), port.0) };
        NonNull::new(object)
            .map(Workgroup)
            .ok_or_else(io::Error::last_os_error)
    }

    pub(crate) fn join(&self) -> io::Result<JoinToken> {
        let mut token = JoinToken {
            signature: 0,
            opaque: [0; 36],
        };
        // SAFETY: a live workgroup and a live token of the system's layout to write to.
        match unsafe { os_workgroup_join(self.0.as_ptr(), &mut token) } {
            0 => Ok(token),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }

    /// Takes the calling thread out again. `token` is of this thread's join of this workgroup,
    /// which [`Joined`](crate::Joined) sees to.
    pub(crate) fn leave(&self, token: &mut JoinToken) {
        // SAFETY: a live workgroup and the token its join wrote, on the same thread, once.
        unsafe { os_workgroup_leave(self.0.as_ptr(), token) };
    }
}

impl Drop for Workgroup {
    fn drop(&mut self) {
        // SAFETY: the one reference this owns.
        unsafe { os_release(self.0.as_ptr()) };
    }
}

/// A send right this process owns.
struct SendRight(mach_port_t);

impl Drop for SendRight {
    fn drop(&mut self) {
        // SAFETY: a right of this task's that nothing else gives back.
        unsafe { mach_port_deallocate(mach_task_self(), self.0) };
    }
}

fn c_string(name: &str) -> io::Result<CString> {
    CString::new(name).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}

fn bootstrap_result(call: &str, result: kern_return_t) -> io::Result<()> {
    if result == KERN_SUCCESS {
        return Ok(());
    }
    // SAFETY: the call returns a static NUL-terminated string for every number.
    let why = unsafe { CStr::from_ptr(bootstrap_strerror(result)) };
    Err(io::Error::other(format!(
        "the system did not {call} the workgroup's name: {}",
        why.to_string_lossy()
    )))
}

/// A Core Audio status as it is documented: four characters where it is made of them, else the
/// number.
fn four_characters(status: i32) -> String {
    let bytes = status.to_be_bytes();
    if bytes.iter().all(|byte| byte.is_ascii_graphic()) {
        bytes.iter().map(|&byte| char::from(byte)).collect()
    } else {
        status.to_string()
    }
}
