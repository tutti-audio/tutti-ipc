#![allow(unsafe_code)]

use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::process::Command;
use std::ptr;

use windows_sys::Win32::Foundation::{
    DUPLICATE_SAME_ACCESS, DuplicateHandle, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE,
    SetHandleInformation,
};
use windows_sys::Win32::System::Memory::{
    CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MapViewOfFile,
    PAGE_READWRITE, UnmapViewOfFile, VirtualQuery,
};
use windows_sys::Win32::System::Threading::GetCurrentProcess;

/// The owned handle of the pagefile-backed section.
#[derive(Debug)]
pub(crate) struct Object(OwnedHandle);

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

/// A view of the whole section, unmapped on drop.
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
    fn new(object: &OwnedHandle) -> io::Result<Mapping> {
        // SAFETY: `object` is an open handle owned by the caller; a view of offset 0 and length 0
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
pub(crate) fn create_object(size: usize) -> io::Result<(Object, Mapping)> {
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
    let mapping = Mapping::new(&handle)?;
    Ok((Object(handle), mapping))
}

/// Takes a copy of the inherited handle `raw` and maps the whole section.
pub(crate) fn open_object(raw: u64) -> Result<(Object, Mapping), ObjectError> {
    let source = usize::try_from(raw).map_err(|_| ObjectError::BadHandle(raw))? as HANDLE;
    let mut copy: HANDLE = ptr::null_mut();
    // SAFETY: duplicates `source` within this process; an invalid number fails with an error.
    let duplicated = unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            source,
            GetCurrentProcess(),
            &mut copy,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if duplicated == 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: `copy` is a handle `DuplicateHandle` just made, owned by nobody else.
    let handle = unsafe { OwnedHandle::from_raw_handle(copy.cast()) };
    let mapping = Mapping::new(&handle)?;
    Ok((Object(handle), mapping))
}

/// Marks the section's handle inheritable: the child `command` spawns holds it at the same value.
pub(crate) fn share_with(object: &Object, _command: &mut Command) -> io::Result<u64> {
    let raw = object.0.as_raw_handle();
    // SAFETY: `raw` is open for the life of the `Region`; the call only sets a flag on it.
    let set = unsafe { SetHandleInformation(raw.cast(), HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) };
    if set == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(raw as usize as u64)
}
