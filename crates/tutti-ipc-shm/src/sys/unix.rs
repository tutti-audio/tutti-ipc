#![allow(unsafe_code)]

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::ptr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rustix::fs::{fstat, ftruncate};
use rustix::io::{FdFlags, fcntl_getfd, fcntl_setfd};
use rustix::mm::{MapFlags, ProtFlags, mmap, munmap};

/// An owned OS handle: a file descriptor here, a `HANDLE` on Windows. It is what travels to
/// another process by `SCM_RIGHTS` or `DuplicateHandle`, and what
/// [`Region::open_owned`](crate::Region::open_owned) takes.
pub type OwnedHandle = OwnedFd;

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

/// Linux maps every page as part of the `mmap`. A memory object's page is mapped writable even
/// when it is faulted in for reading, so a later write does not fault either.
#[cfg(target_os = "linux")]
const MAP_FLAGS: MapFlags = MapFlags::SHARED.union(MapFlags::POPULATE);
/// macOS has no such flag: the pages are touched after the `mmap`.
#[cfg(target_os = "macos")]
const MAP_FLAGS: MapFlags = MapFlags::SHARED;

/// A shared mapping of the whole object, every page faulted in, unmapped on drop.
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
                MAP_FLAGS,
                fd,
                0,
            )
        }?;
        let mapping = Mapping {
            ptr: ptr.cast(),
            len,
        };
        #[cfg(target_os = "macos")]
        super::touch::fault_in(mapping.ptr, mapping.len);
        Ok(mapping)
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
pub(crate) fn create_object(size: usize) -> io::Result<(OwnedFd, Mapping)> {
    let size = page_round(size).ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let fd = new_object()?;
    ftruncate(&fd, size as u64)?;
    seal(&fd)?;
    let mapping = Mapping::new(fd.as_fd(), size)?;
    Ok((fd, mapping))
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

/// A descriptor this process inherited and has not taken: open, with close-on-exec clear, which no
/// descriptor std or this crate opens has. While it lives no other thread of this crate takes one,
/// so two opens of one number cannot both close it.
pub(crate) struct Inherited {
    raw: i32,
    _taking: MutexGuard<'static, ()>,
}

impl Inherited {
    pub(crate) fn new(raw: u64) -> Result<Inherited, ObjectError> {
        static TAKING: Mutex<()> = Mutex::new(());
        let refused = || ObjectError::BadHandle(raw);
        // The standard streams are inherited too, and are never this crate's.
        let number = i32::try_from(raw)
            .ok()
            .filter(|&n| n > 2)
            .ok_or_else(refused)?;
        let taking = TAKING.lock().unwrap_or_else(PoisonError::into_inner);
        let inherited = Inherited {
            raw: number,
            _taking: taking,
        };
        if fcntl_getfd(inherited.borrow())?.contains(FdFlags::CLOEXEC) {
            return Err(refused());
        }
        Ok(inherited)
    }

    pub(crate) fn borrow(&self) -> BorrowedFd<'_> {
        // SAFETY: the borrow lasts no longer than `self` and only reads through the descriptor; a
        // number that names no open descriptor fails each call with `EBADF`, and one that names
        // some other object is refused by the seal, size and header checks.
        unsafe { BorrowedFd::borrow_raw(self.raw) }
    }

    /// Takes the descriptor, which is this process's to close from here on.
    pub(crate) fn take(self) -> OwnedFd {
        // SAFETY: `new` found it open and inheritable, so it came from the parent and nothing in
        // this process owns it; the caller has checked that it is a region, and the lock keeps
        // another open of the same number out.
        unsafe { OwnedFd::from_raw_fd(self.raw) }
    }
}

/// As [`map_object`], for a handle the caller owns.
pub(crate) fn map_owned(handle: &OwnedFd) -> Result<Mapping, ObjectError> {
    map_object(handle.as_fd())
}

/// Maps the whole object `fd`. The mapping does not need the descriptor afterwards.
pub(crate) fn map_object(fd: BorrowedFd<'_>) -> Result<Mapping, ObjectError> {
    // Seals first: a holder of an unsealed object could shrink it between the size and the seal
    // check, and the mapping would then be longer than the object. Once the seals are there the
    // size cannot change, so the size read after them is the size for good.
    check_sealed(fd)?;
    let size = fstat(fd)?.st_size;
    let size = usize::try_from(size).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
    Ok(Mapping::new(fd, size)?)
}

#[cfg(target_os = "linux")]
fn check_sealed(fd: BorrowedFd<'_>) -> Result<(), ObjectError> {
    use rustix::fs::{SealFlags, fcntl_get_seals};
    let seals = fcntl_get_seals(fd).map_err(io::Error::from)?;
    if seals.contains(SealFlags::SHRINK | SealFlags::GROW) {
        Ok(())
    } else {
        Err(ObjectError::NotSealed)
    }
}

#[cfg(target_os = "macos")]
fn check_sealed(_fd: BorrowedFd<'_>) -> Result<(), ObjectError> {
    Ok(())
}

/// A duplicate of an object's descriptor on its way to a child, open while this lives.
#[derive(Debug)]
pub(crate) struct Share(Arc<OwnedFd>);

impl Share {
    /// The descriptor number the child holds: the same as here.
    pub(crate) fn handle(self, _child: &Child) -> io::Result<u64> {
        Ok(self.0.as_raw_fd() as u64)
    }
}

/// Makes the child `command` spawns inherit a duplicate of the object's descriptor, at the number
/// the duplicate has here. The duplicate is the [`Share`]'s alone: the closure in `command` sees it
/// through a `Weak`, so it closes with the `Share`, however long the `Command` lives.
pub(crate) fn share_with(object: &OwnedFd, command: &mut Command) -> io::Result<Share> {
    let share = Arc::new(object.try_clone()?);
    let weak = Arc::downgrade(&share);
    // SAFETY: the closure runs in the forked child before `exec`. It upgrades a `Weak` (an atomic
    // count, never the last one dropped there) and calls `fcntl`, which is async-signal-safe; it
    // allocates nothing and takes no lock.
    unsafe {
        command.pre_exec(move || {
            // Gone once the share is finished: a later spawn gets nothing.
            if let Some(fd) = weak.upgrade() {
                fcntl_setfd(&*fd, FdFlags::empty())?;
            }
            Ok(())
        });
    }
    Ok(Share(share))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::os::fd::AsFd;

    use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, ftruncate, memfd_create};

    use super::*;

    fn memfd(len: u64, seals: SealFlags) -> OwnedFd {
        let fd = memfd_create(
            "tutti-ipc-test",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .unwrap();
        ftruncate(&fd, len).unwrap();
        if !seals.is_empty() {
            fcntl_add_seals(&fd, seals).unwrap();
        }
        fd
    }

    #[test]
    fn an_object_that_can_still_shrink_is_refused() {
        for seals in [SealFlags::empty(), SealFlags::SHRINK, SealFlags::GROW] {
            let fd = memfd(4096, seals);
            assert!(
                matches!(map_object(fd.as_fd()), Err(ObjectError::NotSealed)),
                "{seals:?}"
            );
        }
        let fd = memfd(4096, SealFlags::SHRINK | SealFlags::GROW);
        assert!(map_object(fd.as_fd()).is_ok());
    }

    #[test]
    fn a_regular_file_is_not_an_object() {
        let file = std::fs::File::open(std::env::current_exe().unwrap()).unwrap();
        assert!(map_object(file.as_fd()).is_err());
    }
}
