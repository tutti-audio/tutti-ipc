#![allow(unsafe_code)]

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::ptr;

use rustix::fs::{fstat, ftruncate};
use rustix::io::{FdFlags, fcntl_dupfd_cloexec, fcntl_getfd, fcntl_setfd};
use rustix::mm::{MapFlags, ProtFlags, mmap, munmap};

/// The owned descriptor of the memory object.
#[derive(Debug)]
pub(crate) struct Object(OwnedFd);

/// Why an inherited descriptor is not a usable object.
#[derive(Debug)]
pub(crate) enum ObjectError {
    Io(io::Error),
    BadHandle(u64),
    /// Linux: the object has no seals that stop it shrinking or growing.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    NotSealed,
}

impl From<io::Error> for ObjectError {
    fn from(error: io::Error) -> Self {
        ObjectError::Io(error)
    }
}

impl From<rustix::io::Errno> for ObjectError {
    fn from(error: rustix::io::Errno) -> Self {
        ObjectError::Io(error.into())
    }
}

/// A shared mapping of the whole object, unmapped on drop.
#[derive(Debug)]
pub(crate) struct Mapping {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: the mapping is plain memory with no thread affinity; every access through it is an
// atomic operation (see `Region`), so sharing it between threads is what its users do.
unsafe impl Send for Mapping {}
// SAFETY: as for `Send`.
unsafe impl Sync for Mapping {}

impl Mapping {
    fn new(fd: BorrowedFd<'_>, len: usize) -> io::Result<Mapping> {
        // SAFETY: a null hint with no `MAP_FIXED` never replaces an existing mapping; `fd` is a
        // memory object of at least `len` bytes (the caller checked its size), and on Linux a
        // sealed one that cannot shrink, so no access in `0..len` faults. The mapping is only
        // ever read and written through atomics.
        let ptr = unsafe {
            mmap(
                ptr::null_mut(),
                len,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED,
                fd,
                0,
            )
        }?;
        Ok(Mapping {
            ptr: ptr.cast(),
            len,
        })
    }

    pub(crate) fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are what `mmap` returned and were passed to it; nothing
        // borrows the mapping any more (every cell holds the owning `Arc`).
        let _ = unsafe { munmap(self.ptr.cast(), self.len) };
    }
}

fn page_round(size: usize) -> Option<usize> {
    let page = rustix::param::page_size();
    size.checked_add(page - 1).map(|s| s & !(page - 1))
}

/// Creates a memory object of `size` bytes (rounded up to a page) and maps it.
pub(crate) fn create_object(size: usize) -> io::Result<(Object, Mapping)> {
    let size = page_round(size).ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let fd = new_object()?;
    ftruncate(&fd, size as u64)?;
    seal(&fd)?;
    let mapping = Mapping::new(fd.as_fd(), size)?;
    Ok((Object(fd), mapping))
}

#[cfg(target_os = "linux")]
fn new_object() -> io::Result<OwnedFd> {
    use rustix::fs::{MemfdFlags, memfd_create};
    Ok(memfd_create(
        "tutti-ipc",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )?)
}

#[cfg(target_os = "linux")]
fn seal(fd: &OwnedFd) -> io::Result<()> {
    use rustix::fs::{SealFlags, fcntl_add_seals};
    Ok(fcntl_add_seals(
        fd,
        SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL,
    )?)
}

/// macOS: a POSIX shared memory object has no seals; its name is removed at once, so no other
/// process can open it and only inherited descriptors reach it.
#[cfg(target_os = "macos")]
fn new_object() -> io::Result<OwnedFd> {
    use rustix::fs::Mode;
    use std::hash::{BuildHasher, Hasher, RandomState};

    use rustix::shm;

    // macOS limits a shared memory name to 31 bytes: "/ti-" and 16 hex digits.
    for _ in 0..16 {
        // A random 64-bit number from the standard library's per-process random keys.
        let random = RandomState::new().build_hasher().finish();
        let name = format!("/ti-{random:016x}");
        match shm::open(
            name.as_str(),
            shm::OFlags::RDWR | shm::OFlags::CREATE | shm::OFlags::EXCL,
            Mode::RUSR | Mode::WUSR,
        ) {
            Ok(fd) => {
                let unlinked = shm::unlink(name.as_str());
                fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
                unlinked?;
                return Ok(fd);
            }
            Err(rustix::io::Errno::EXIST) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(io::Error::from(io::ErrorKind::AlreadyExists))
}

#[cfg(target_os = "macos")]
fn seal(_fd: &OwnedFd) -> io::Result<()> {
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("tutti-ipc-shm supports Linux, macOS 15 and later, and Windows");

/// Takes a copy of the inherited descriptor `raw` and maps the whole object.
pub(crate) fn open_object(raw: u64) -> Result<(Object, Mapping), ObjectError> {
    let raw_fd = i32::try_from(raw).map_err(|_| ObjectError::BadHandle(raw))?;
    // SAFETY: the borrow lasts for the two calls below and only reads the descriptor's flags and
    // duplicates it; a number that names no open descriptor fails with `EBADF`, and one that names
    // some other descriptor is rejected by the size and header checks that follow.
    let borrowed = unsafe { BorrowedFd::borrow_raw(raw_fd) };
    fcntl_getfd(borrowed)?;
    let fd = fcntl_dupfd_cloexec(borrowed, 3)?;
    // The inherited number is not needed again: keep it from leaking into this process's own children.
    fcntl_setfd(borrowed, FdFlags::CLOEXEC)?;
    let size = fstat(&fd)?.st_size;
    let size = usize::try_from(size).map_err(|_| ObjectError::BadHandle(raw))?;
    check_sealed(&fd)?;
    let mapping = Mapping::new(fd.as_fd(), size)?;
    Ok((Object(fd), mapping))
}

#[cfg(target_os = "linux")]
fn check_sealed(fd: &OwnedFd) -> Result<(), ObjectError> {
    use rustix::fs::{SealFlags, fcntl_get_seals};
    let seals = fcntl_get_seals(fd).map_err(io::Error::from)?;
    if seals.contains(SealFlags::SHRINK | SealFlags::GROW) {
        Ok(())
    } else {
        Err(ObjectError::NotSealed)
    }
}

#[cfg(target_os = "macos")]
fn check_sealed(_fd: &OwnedFd) -> Result<(), ObjectError> {
    Ok(())
}

/// Makes the child `command` spawns inherit the object's descriptor, at the same number.
pub(crate) fn share_with(object: &Object, command: &mut Command) -> io::Result<u64> {
    let raw = object.0.as_raw_fd();
    // SAFETY: the closure runs in the forked child before `exec` and calls only `fcntl`, which is
    // async-signal-safe; it allocates nothing and takes no lock. The descriptor stays open in the
    // parent for the life of the `Region`, which the caller keeps alive until the spawn returns.
    unsafe {
        command.pre_exec(move || {
            // SAFETY: `raw` is open in the child (inherited across `fork`).
            let fd = BorrowedFd::borrow_raw(raw);
            fcntl_setfd(fd, FdFlags::empty())?;
            Ok(())
        });
    }
    Ok(raw as u64)
}
