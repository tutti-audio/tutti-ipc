#![allow(unsafe_code)]

use std::io;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle};
use std::process::{Child, Command};
use std::ptr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use windows_sys::Win32::Foundation::{
    DUPLICATE_SAME_ACCESS, DuplicateHandle, GetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT,
    INVALID_HANDLE_VALUE, SetHandleInformation,
};
use windows_sys::Win32::System::Memory::{
    CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MapViewOfFile,
    PAGE_READWRITE, UnmapViewOfFile, VirtualQuery,
};
use windows_sys::Win32::System::Threading::GetCurrentProcess;

/// An owned OS handle: a `HANDLE` here, a file descriptor on Unix. It is what travels to
/// another process by `DuplicateHandle` or `SCM_RIGHTS`, and what
/// [`Region::open_owned`](crate::Region::open_owned) takes.
pub type OwnedHandle = std::os::windows::io::OwnedHandle;

/// Why an inherited handle is not a usable section.
#[derive(Debug)]
pub(crate) enum ObjectError {
    Io(io::Error),
    BadHandle(u64),
    /// Never produced here: a section cannot shrink.
    #[allow(dead_code)]
    NotSealed,
}

impl From<io::Error> for ObjectError {
    fn from(error: io::Error) -> Self {
        ObjectError::Io(error)
    }
}

/// A view of the whole section, every page faulted in, unmapped on drop.
#[derive(Debug)]
pub(crate) struct Mapping {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: the view is plain memory with no thread affinity; every access through it is an atomic
// operation (see `Region`).
unsafe impl Send for Mapping {}
// SAFETY: as for `Send`.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// Maps all of `object` and reads the size the system gave the view.
    fn new(object: BorrowedHandle<'_>) -> io::Result<Mapping> {
        // SAFETY: `object` is a handle open for the length of the call; a view of offset 0 and length 0
        // maps the whole section, and the view is released in `drop`.
        let view = unsafe { MapViewOfFile(object.as_raw_handle(), FILE_MAP_ALL_ACCESS, 0, 0, 0) };
        if view.Value.is_null() {
            return Err(io::Error::last_os_error());
        }
        let ptr: *mut u8 = view.Value.cast();
        let mut info: MEMORY_BASIC_INFORMATION = {
            // SAFETY: `MEMORY_BASIC_INFORMATION` is plain data; all zeros is a valid value.
            unsafe { std::mem::zeroed() }
        };
        // SAFETY: `ptr` is the base of the view just mapped and `info` is a writable
        // `MEMORY_BASIC_INFORMATION` of the size passed.
        let written = unsafe {
            VirtualQuery(
                ptr.cast(),
                &mut info,
                std::mem::size_of::<MEMORY_BASIC_INFORMATION>(),
            )
        };
        if written == 0 {
            let error = io::Error::last_os_error();
            // SAFETY: `view` was returned by `MapViewOfFile` and is released once.
            unsafe { UnmapViewOfFile(view) };
            return Err(error);
        }
        super::touch::fault_in(ptr, info.RegionSize);
        Ok(Mapping {
            ptr,
            len: info.RegionSize,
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
        // SAFETY: `ptr` is the base address `MapViewOfFile` returned; nothing borrows the view
        // any more (every cell holds the owning `Arc`).
        unsafe {
            UnmapViewOfFile(
                windows_sys::Win32::System::Memory::MEMORY_MAPPED_VIEW_ADDRESS {
                    Value: self.ptr.cast(),
                },
            );
        }
    }
}

/// Creates an unnamed pagefile-backed section of `size` bytes and maps it.
pub(crate) fn create_object(size: usize) -> io::Result<(OwnedHandle, Mapping)> {
    let size = size as u64;
    // SAFETY: an invalid file handle asks for a pagefile-backed section; no security attributes
    // and no name, so the handle is not inheritable and nothing can open the section by name.
    let raw = unsafe {
        CreateFileMappingW(
            INVALID_HANDLE_VALUE,
            ptr::null(),
            PAGE_READWRITE,
            (size >> 32) as u32,
            size as u32,
            ptr::null(),
        )
    };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a handle just created and owned by nobody else.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let mapping = Mapping::new(handle.as_handle())?;
    Ok((handle, mapping))
}

/// A handle this process was given and has not taken: open and inheritable, which no handle std
/// or this crate opens in its own process is. While it lives no other thread of this crate takes
/// one, so two opens of one number cannot both close it.
pub(crate) struct Inherited {
    raw: HANDLE,
    _taking: MutexGuard<'static, ()>,
}

impl Inherited {
    pub(crate) fn new(raw: u64) -> Result<Inherited, ObjectError> {
        static TAKING: Mutex<()> = Mutex::new(());
        let refused = || ObjectError::BadHandle(raw);
        let value = usize::try_from(raw).map_err(|_| refused())? as HANDLE;
        let taking = TAKING.lock().unwrap_or_else(PoisonError::into_inner);
        let mut flags = 0;
        // SAFETY: only reads the flags of `value` into a writable word; a number that names no
        // open handle makes the call fail.
        if unsafe { GetHandleInformation(value, &mut flags) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        if flags & HANDLE_FLAG_INHERIT == 0 {
            return Err(refused());
        }
        Ok(Inherited {
            raw: value,
            _taking: taking,
        })
    }

    pub(crate) fn borrow(&self) -> BorrowedHandle<'_> {
        // SAFETY: `new` found the handle open, and nothing owns it until `take`; the borrow lasts
        // no longer than `self`.
        unsafe { BorrowedHandle::borrow_raw(self.raw.cast()) }
    }

    /// Takes the handle, which is this process's to close from here on and is not inherited by
    /// what it spawns.
    pub(crate) fn take(self) -> io::Result<OwnedHandle> {
        // SAFETY: `raw` is open (checked in `new`, under the lock still held).
        if unsafe { SetHandleInformation(self.raw, HANDLE_FLAG_INHERIT, 0) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the parent made this handle in this process for it to own, nothing here owns it
        // yet, and it is no longer marked as untaken.
        Ok(unsafe { OwnedHandle::from_raw_handle(self.raw.cast()) })
    }
}

/// As [`map_object`], for a handle the caller owns.
pub(crate) fn map_owned(handle: &OwnedHandle) -> Result<Mapping, ObjectError> {
    map_object(handle.as_handle())
}

/// Maps the whole section `handle`. The view does not need the handle afterwards.
pub(crate) fn map_object(handle: BorrowedHandle<'_>) -> Result<Mapping, ObjectError> {
    Ok(Mapping::new(handle)?)
}

/// A handle on its way to a child. Nothing is inherited at the spawn: the handle stays private to
/// this process until `handle` duplicates it into the spawned child.
#[derive(Debug)]
pub(crate) struct Share {
    object: Arc<OwnedHandle>,
    /// The child's copy is made inheritable: the mark [`Inherited`] looks for.
    to_take: bool,
}

impl Share {
    pub(crate) fn new(handle: OwnedHandle, to_take: bool) -> Share {
        Share {
            object: Arc::new(handle),
            to_take,
        }
    }

    /// Duplicates the handle into `child`'s process and returns its value there.
    pub(crate) fn handle(self, child: &Child) -> io::Result<u64> {
        let mut copy: HANDLE = ptr::null_mut();
        // SAFETY: both process handles are open (this process, and `child`, which the caller
        // holds); the source is open for as long as `self`; the copy's value is valid only in the
        // child.
        let duplicated = unsafe {
            DuplicateHandle(
                GetCurrentProcess(),
                self.object.as_raw_handle().cast(),
                child.as_raw_handle().cast(),
                &mut copy,
                0,
                i32::from(self.to_take),
                DUPLICATE_SAME_ACCESS,
            )
        };
        if duplicated == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(copy as usize as u64)
    }
}

/// Nothing to arrange before the spawn: the section is not inherited.
pub(crate) fn share_with(object: &OwnedHandle, _command: &mut Command) -> io::Result<Share> {
    Ok(Share::new(object.try_clone()?, true))
}
