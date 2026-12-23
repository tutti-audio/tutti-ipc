use std::ffi::c_void;
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::process;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::sys;

/// A group of threads that macOS schedules together, of this process or opened from another.
///
/// A clone is the same workgroup.
#[derive(Clone)]
pub struct Workgroup(Arc<Inner>);

struct Inner {
    object: sys::Workgroup,
    /// The name other processes open it by, once it has one.
    name: OnceLock<String>,
}

impl Workgroup {
    /// Returns the workgroup of the audio device with the Core Audio id `device` (an `AudioObjectID`).
    ///
    /// It is the one this process plays on the device in: another process gets a workgroup of its own.
    ///
    /// # Errors
    ///
    /// There is no such device, or it has no workgroup.
    pub fn of_device(device: u32) -> io::Result<Workgroup> {
        sys::Workgroup::of_device(device).map(Workgroup::new)
    }

    /// Makes a `Workgroup` of an `os_workgroup_t` of your own, such as the one an audio unit gives.
    ///
    /// # Safety
    ///
    /// `object` is a live `os_workgroup_t`, and a reference to it that you own passes to the `Workgroup`, which
    /// releases it.
    #[allow(unsafe_code)]
    pub unsafe fn from_raw(object: NonNull<c_void>) -> Workgroup {
        // SAFETY: the caller's promise.
        Workgroup::new(unsafe { sys::Workgroup::from_raw(object) })
    }

    /// Opens the workgroup another process [named](Workgroup::name).
    ///
    /// # Errors
    ///
    /// No running process has named a workgroup so, or this process may not look it up.
    pub fn open(name: &str) -> io::Result<Workgroup> {
        sys::Workgroup::look_up(name).map(Workgroup::new)
    }

    fn new(object: sys::Workgroup) -> Workgroup {
        Workgroup(Arc::new(Inner {
            object,
            name: OnceLock::new(),
        }))
    }

    /// Returns a name by which other processes can [open](Workgroup::open) this workgroup.
    ///
    /// The first call registers it with the system, which keeps the name until this process ends. Later calls, also on
    /// a clone, return the same name. Any process of the same user can open it, and gets nothing from it but a place in
    /// the workgroup.
    ///
    /// # Errors
    ///
    /// The system refuses to register a name, as it can for an app in a sandbox.
    pub fn name(&self) -> io::Result<&str> {
        /// The number of the next name.
        static NEXT: AtomicU64 = AtomicU64::new(0);

        let Inner { object, name } = &*self.0;
        if let Some(name) = name.get() {
            return Ok(name);
        }
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let new = format!("tutti-ipc-workgroup.{}.{number}", process::id());
        object.register(&new)?;
        // Of two threads that get here at once, both return the name that was set first.
        Ok(name.get_or_init(|| new))
    }

    /// Puts the calling thread in the workgroup, until the returned guard is dropped.
    ///
    /// A thread is in one workgroup at a time. This does not allocate, and neither does the drop.
    ///
    /// # Errors
    ///
    /// - The thread is in a workgroup already.
    /// - The workgroup has ended, as an audio device's does when the device is unplugged.
    /// - The thread has no time constraint, on a system that asks for one.
    pub fn join(&self) -> io::Result<Joined<'_>> {
        let token = self.0.object.join()?;
        Ok(Joined {
            workgroup: self,
            token,
            thread: PhantomData,
        })
    }
}

impl fmt::Debug for Workgroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Workgroup")
            .field("name", &self.0.name.get())
            .finish_non_exhaustive()
    }
}

/// The calling thread's place in a [`Workgroup`]. The thread leaves when this is dropped.
///
/// Drop it before the thread ends: the system does not allow a thread to end in a workgroup.
#[must_use = "the thread leaves the workgroup when this is dropped"]
pub struct Joined<'a> {
    workgroup: &'a Workgroup,
    token: sys::JoinToken,
    /// Only the thread that joined can leave, so this is not `Send`.
    thread: PhantomData<*const ()>,
}

impl Drop for Joined<'_> {
    fn drop(&mut self) {
        self.workgroup.0.object.leave(&mut self.token);
    }
}

impl fmt::Debug for Joined<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Joined")
            .field("workgroup", self.workgroup)
            .finish_non_exhaustive()
    }
}
