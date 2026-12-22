//! Two named pipes, one for each direction, opened for overlapped I/O so that a wait can also
//! watch a stop event. Handles travel as values duplicated into the child.

#![allow(unsafe_code)]

use std::hash::{BuildHasher, Hasher, RandomState};
use std::io;
use std::mem::ManuallyDrop;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::process::{Child, Command};
use std::ptr;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use tutti_ipc_shm::{Handle, ShareError};
use windows_sys::Win32::Foundation::{
    DUPLICATE_CLOSE_SOURCE, DUPLICATE_SAME_ACCESS, DuplicateHandle, ERROR_BROKEN_PIPE,
    ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_OPERATION_ABORTED, ERROR_PIPE_CONNECTED,
    ERROR_PIPE_NOT_CONNECTED, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
    WAIT_OBJECT_0,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, FILE_NAME_INFO, FileNameInfo,
    GetFileInformationByHandleEx, OPEN_EXISTING, PIPE_ACCESS_INBOUND, PIPE_ACCESS_OUTBOUND,
    ReadFile, WriteFile,
};
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
};
use windows_sys::Win32::System::Threading::{
    CreateEventW, GetCurrentProcess, INFINITE, SetEvent, WaitForMultipleObjects,
    WaitForSingleObject,
};

use crate::ends::MAX_HANDLES;

/// The part of a pipe's name that says it is one of this crate's.
const PREFIX: &str = "tutti-ipc-channel-";
const BUFFER: u32 = 64 * 1024;

/// The handle values `open` has taken and not yet closed, so that none gets two owners.
static OPENED: Mutex<Vec<usize>> = Mutex::new(Vec::new());

fn raw(handle: &OwnedHandle) -> HANDLE {
    handle.as_raw_handle().cast()
}

fn owned(handle: HANDLE) -> io::Result<OwnedHandle> {
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a handle a call just returned, owned by nobody else.
    Ok(unsafe { OwnedHandle::from_raw_handle(handle.cast()) })
}

/// A manual-reset event, not set, not inherited.
fn event() -> io::Result<OwnedHandle> {
    // SAFETY: no security attributes and no name.
    owned(unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) })
}

fn is_set(event: &OwnedHandle) -> bool {
    // SAFETY: an open event handle.
    unsafe { WaitForSingleObject(raw(event), 0) == WAIT_OBJECT_0 }
}

fn gone(error: &io::Error) -> bool {
    error.raw_os_error().is_some_and(|code| {
        [
            ERROR_BROKEN_PIPE,
            ERROR_NO_DATA,
            ERROR_PIPE_NOT_CONNECTED,
            ERROR_OPERATION_ABORTED,
        ]
        .contains(&(code as u32))
    })
}

#[derive(Debug)]
struct Pipe {
    handle: ManuallyDrop<OwnedHandle>,
    opened: bool,
}

impl Drop for Pipe {
    fn drop(&mut self) {
        let mut opened = OPENED.lock().unwrap_or_else(PoisonError::into_inner);
        let value = self.handle.as_raw_handle() as usize;
        // SAFETY: dropped once, here, and not used again.
        unsafe { ManuallyDrop::drop(&mut self.handle) };
        if self.opened {
            opened.retain(|&other| other != value);
        }
    }
}

/// One end of one pipe, with the event its operations complete on and the event that ends them.
#[derive(Debug)]
struct End {
    pipe: Pipe,
    done: OwnedHandle,
    stop: Arc<OwnedHandle>,
}

impl End {
    fn new(handle: OwnedHandle, opened: bool, stop: Arc<OwnedHandle>) -> io::Result<End> {
        Ok(End {
            pipe: Pipe {
                handle: ManuallyDrop::new(handle),
                opened,
            },
            done: event()?,
            stop,
        })
    }

    /// Starts an overlapped operation and waits for it, or for the stop event, which cancels it.
    ///
    /// # Safety
    ///
    /// `start` starts at most one operation, on the handle and `OVERLAPPED` it is given, whose
    /// buffer outlives this call.
    unsafe fn run(&self, start: impl FnOnce(HANDLE, *mut OVERLAPPED) -> i32) -> io::Result<usize> {
        let pipe = raw(&self.pipe.handle);
        // SAFETY: `OVERLAPPED` is plain data; all zeros is a valid value.
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        overlapped.hEvent = raw(&self.done);
        if start(pipe, &mut overlapped) == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                return Err(error);
            }
        }
        let events = [raw(&self.done), raw(&self.stop)];
        // SAFETY: two open event handles.
        let woke = unsafe { WaitForMultipleObjects(2, events.as_ptr(), 0, INFINITE) };
        if woke != WAIT_OBJECT_0 {
            // SAFETY: cancels the operation just started; it may have completed already.
            unsafe { CancelIoEx(pipe, &overlapped) };
        }
        let mut count = 0;
        // SAFETY: waits until the operation is over, so neither `overlapped` nor the buffer is
        // used by the system after this.
        if unsafe { GetOverlappedResult(pipe, &overlapped, &mut count, 1) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(count as usize)
    }
}

#[derive(Debug)]
pub(crate) struct Writer {
    end: End,
    /// The parent's: the child's process, set by `Share::handles`. `None` in the child.
    child: Option<Arc<OnceLock<OwnedHandle>>>,
}

/// Closes a handle that was duplicated into `child`.
fn close_in(child: HANDLE, value: u64) {
    // SAFETY: `child` is an open process handle and `value` a handle made in that process that it
    // has not been told of; with no target process the call only closes it.
    unsafe {
        DuplicateHandle(
            child,
            value as usize as HANDLE,
            ptr::null_mut(),
            ptr::null_mut(),
            0,
            0,
            DUPLICATE_CLOSE_SOURCE,
        )
    };
}

fn duplicate_into(child: HANDLE, handle: BorrowedHandle<'_>) -> io::Result<u64> {
    let mut copy: HANDLE = ptr::null_mut();
    // SAFETY: both process handles are open and `handle` is borrowed for the call; the copy is
    // not inheritable and its value means something only in the child.
    let ok = unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            handle.as_raw_handle().cast(),
            child,
            &mut copy,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        )
    };
    if ok == 0 {
        let error = io::Error::last_os_error();
        // SAFETY: `child` is an open process handle.
        if unsafe { WaitForSingleObject(child, 0) } == WAIT_OBJECT_0 {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        return Err(error);
    }
    Ok(copy as usize as u64)
}

impl Writer {
    /// Writes the head and the values of the handles duplicated into the child. A child that did
    /// not get the whole of it owns none of them, so they are closed there.
    pub(crate) fn write_head(&mut self, head: &[u8], handles: &[OwnedHandle]) -> io::Result<()> {
        if handles.is_empty() {
            return self.write(head);
        }
        let child = self
            .child
            .as_ref()
            .and_then(|child| child.get())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "handles sent before Share::handles",
                )
            })?;
        let child = raw(child);
        let mut bytes = head.to_vec();
        let mut values = Vec::with_capacity(handles.len());
        let result = handles
            .iter()
            .try_for_each(|handle| {
                let value = duplicate_into(child, handle.as_handle())?;
                values.push(value);
                bytes.extend_from_slice(&value.to_le_bytes());
                Ok(())
            })
            .and_then(|()| self.write(&bytes));
        if result.is_err() {
            values.into_iter().for_each(|value| close_in(child, value));
        }
        result
    }

    pub(crate) fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            if is_set(&self.end.stop) {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            // SAFETY: one `WriteFile` of `len` readable bytes that outlive the call.
            let written = unsafe {
                self.end.run(|pipe, overlapped| {
                    WriteFile(pipe, bytes.as_ptr(), len, ptr::null_mut(), overlapped)
                })
            };
            match written {
                Ok(n) => bytes = &bytes[n..],
                Err(error) if gone(&error) => return Err(io::ErrorKind::BrokenPipe.into()),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Reader {
    end: End,
    arrived: Vec<OwnedHandle>,
}

impl Reader {
    pub(crate) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if is_set(&self.end.stop) {
            return Ok(0);
        }
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: one `ReadFile` into `len` writable bytes that outlive the call.
        let read = unsafe {
            self.end.run(|pipe, overlapped| {
                ReadFile(pipe, buf.as_mut_ptr(), len, ptr::null_mut(), overlapped)
            })
        };
        match read {
            Err(error) if gone(&error) => Ok(0),
            other => other,
        }
    }

    /// Reads the values of `count` handles the parent duplicated into this process. Only the
    /// child's receiver asks for any: the parent's refuses a count first, so no number a child
    /// writes is ever taken for a handle.
    pub(crate) fn read_table(&mut self, count: usize) -> io::Result<()> {
        let mut table = [0; MAX_HANDLES * 8];
        let table = &mut table[..count * 8];
        let mut done = 0;
        while done < table.len() {
            match self.read(&mut table[done..])? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => done += n,
            }
        }
        for value in table.as_chunks::<8>().0 {
            let value = u64::from_le_bytes(*value);
            // SAFETY: the parent, which is trusted, duplicated this handle into this process and
            // sends its value once; nothing else here knows of it.
            let handle = unsafe { OwnedHandle::from_raw_handle(value as usize as _) };
            self.arrived.push(handle);
        }
        Ok(())
    }

    pub(crate) fn take(&mut self) -> Vec<OwnedHandle> {
        std::mem::take(&mut self.arrived)
    }

    pub(crate) fn stop(&self) -> Stop {
        Stop(self.end.stop.clone())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Stop(Arc<OwnedHandle>);

impl Stop {
    pub(crate) fn stop(&self) {
        // SAFETY: an open event handle.
        unsafe { SetEvent(raw(&self.0)) };
    }
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

/// A new pipe: this process's end (`access` says its direction) and the child's.
fn pipe(access: u32) -> io::Result<(OwnedHandle, OwnedHandle)> {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = wide(&format!(
        r"\\.\pipe\{PREFIX}{}-{}-{:016x}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        RandomState::new().build_hasher().finish()
    ));
    // SAFETY: `name` is terminated; no security attributes, so the handle is not inherited.
    let server = owned(unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            access | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_TYPE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            BUFFER,
            BUFFER,
            0,
            ptr::null(),
        )
    })?;
    let client_access = if access == PIPE_ACCESS_INBOUND {
        GENERIC_WRITE
    } else {
        GENERIC_READ
    };
    // The pipe has one instance, so when this opens it, no other process has.
    // SAFETY: `name` is terminated; no security attributes and no template.
    let client = owned(unsafe {
        CreateFileW(
            name.as_ptr(),
            client_access,
            0,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED,
            ptr::null_mut(),
        )
    })?;
    let done = event()?;
    // SAFETY: `OVERLAPPED` is plain data; all zeros is a valid value.
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    overlapped.hEvent = raw(&done);
    // SAFETY: the client is connected already, so the call ends at once with
    // `ERROR_PIPE_CONNECTED` and leaves nothing pending.
    if unsafe { ConnectNamedPipe(raw(&server), &mut overlapped) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_PIPE_CONNECTED as i32) {
            return Err(error);
        }
    }
    Ok((server, client))
}

#[derive(Debug)]
pub(crate) struct ChildEnd {
    read: OwnedHandle,
    write: OwnedHandle,
    child: Arc<OnceLock<OwnedHandle>>,
}

pub(crate) fn pair() -> io::Result<(Writer, Reader, ChildEnd)> {
    let (to_child, child_read) = pipe(PIPE_ACCESS_OUTBOUND)?;
    let (from_child, child_write) = pipe(PIPE_ACCESS_INBOUND)?;
    let stop = Arc::new(event()?);
    let child = Arc::new(OnceLock::new());
    let writer = Writer {
        end: End::new(to_child, false, stop.clone())?,
        child: Some(child.clone()),
    };
    let reader = Reader {
        end: End::new(from_child, false, stop)?,
        arrived: Vec::new(),
    };
    let child = ChildEnd {
        read: child_read,
        write: child_write,
        child,
    };
    Ok((writer, reader, child))
}

impl ChildEnd {
    /// Nothing to arrange before the spawn: the pipes are not inherited.
    pub(crate) fn share_with(self, _command: &mut Command) -> Share {
        Share(self)
    }
}

#[derive(Debug)]
pub(crate) struct Share(ChildEnd);

impl Share {
    /// Duplicates the child's ends into it and closes them here, so that its exit ends the pipes.
    pub(crate) fn handles(self, child: &Child) -> Result<(Handle, Option<Handle>), ShareError> {
        let read = tutti_ipc_shm::Share::from_handle(self.0.read).handle(child)?;
        let write = tutti_ipc_shm::Share::from_handle(self.0.write).handle(child)?;
        let process = child.as_handle().try_clone_to_owned()?;
        // Set once: a share is consumed by this.
        let _ = self.0.child.set(process);
        Ok((read, Some(write)))
    }
}

/// Whether `handle` is one of this crate's pipes, by its name.
fn is_ours(handle: HANDLE) -> bool {
    const ROOM: usize = 256;
    #[repr(C)]
    struct Name {
        info: FILE_NAME_INFO,
        rest: [u16; ROOM],
    }
    // SAFETY: plain data; all zeros is a valid value.
    let mut name: Name = unsafe { std::mem::zeroed() };
    // SAFETY: `name` is writable for the size given; a bad handle makes the call fail.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileNameInfo,
            ptr::from_mut(&mut name).cast(),
            std::mem::size_of::<Name>() as u32,
        )
    };
    if ok == 0 {
        return false;
    }
    let len = (name.info.FileNameLength as usize / 2).min(ROOM);
    // SAFETY: the name starts at `FileName` and runs into `rest`, inside `name`.
    let units = unsafe {
        std::slice::from_raw_parts(
            ptr::from_ref(&name)
                .cast::<u8>()
                .add(std::mem::offset_of!(FILE_NAME_INFO, FileName))
                .cast::<u16>(),
            len,
        )
    };
    String::from_utf16_lossy(units)
        .trim_start_matches('\\')
        .starts_with(PREFIX)
}

pub(crate) fn open(first: Handle, second: Option<Handle>) -> io::Result<(Writer, Reader)> {
    let refused = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a channel's handles, or opened already",
        )
    };
    let second = second.ok_or_else(refused)?;
    let value = |handle: Handle| usize::try_from(handle.get()).map_err(|_| refused());
    let (read, write) = (value(first)?, value(second)?);
    let stop = Arc::new(event()?);
    let (read, write) = {
        let mut opened = OPENED.lock().unwrap_or_else(PoisonError::into_inner);
        let free = |value: usize| !opened.contains(&value) && is_ours(value as HANDLE);
        if read == write || !free(read) || !free(write) {
            return Err(refused());
        }
        opened.extend([read, write]);
        // SAFETY: open handles to pipes of this crate that no `Pipe` here owns (checked under the
        // lock): the parent duplicated them into this process for this call.
        unsafe {
            (
                OwnedHandle::from_raw_handle(read as _),
                OwnedHandle::from_raw_handle(write as _),
            )
        }
    };
    let writer = Writer {
        end: End::new(write, true, stop.clone())?,
        child: None,
    };
    let reader = Reader {
        end: End::new(read, true, stop)?,
        arrived: Vec::new(),
    };
    Ok((writer, reader))
}
