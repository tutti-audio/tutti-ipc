//! Two socket pairs, one for each direction, so that dropping a sender or a receiver closes its
//! descriptor, which the peer is told of. Descriptors travel as `SCM_RIGHTS`.

#![allow(unsafe_code)]

use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use rustix::io::{Errno, FdFlags, fcntl_dupfd_cloexec, fcntl_getfd, fcntl_setfd, retry_on_intr};
use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
    SendAncillaryBuffer, SendAncillaryMessage, SendFlags, Shutdown, SocketFlags, SocketType,
    recvmsg, sendmsg, shutdown, socketpair, sockopt,
};
use tutti_ipc_shm::{Handle, ShareError};

use crate::ends::MAX_HANDLES;

#[cfg(target_os = "linux")]
const SEND_FLAGS: SendFlags = SendFlags::NOSIGNAL;
/// macOS: the socket option set in `pair` stops the signal.
#[cfg(not(target_os = "linux"))]
const SEND_FLAGS: SendFlags = SendFlags::empty();

#[cfg(target_os = "linux")]
const RECV_FLAGS: RecvFlags = RecvFlags::CMSG_CLOEXEC;
/// macOS: close-on-exec is set on each descriptor after it arrives.
#[cfg(not(target_os = "linux"))]
const RECV_FLAGS: RecvFlags = RecvFlags::empty();

/// The descriptors one `recvmsg` has room for: more than any system puts in one message, so none
/// is cut off (and on macOS lost in this process).
const ROOM: usize = 512;

fn peer_gone(error: Errno) -> io::Error {
    match error {
        Errno::PIPE | Errno::CONNRESET | Errno::NOTCONN => io::ErrorKind::BrokenPipe.into(),
        other => other.into(),
    }
}

#[derive(Debug)]
pub(crate) struct Writer(Arc<OwnedFd>);

impl Writer {
    fn send(&mut self, bytes: &[u8], fds: &[BorrowedFd<'_>]) -> io::Result<usize> {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_HANDLES))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        if !fds.is_empty() && !control.push(SendAncillaryMessage::ScmRights(fds)) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        retry_on_intr(|| sendmsg(&self.0, &[IoSlice::new(bytes)], &mut control, SEND_FLAGS))
            .map_err(peer_gone)
    }

    pub(crate) fn write_head(&mut self, head: &[u8], handles: &[OwnedFd]) -> io::Result<()> {
        let fds: Vec<BorrowedFd<'_>> = handles.iter().map(AsFd::as_fd).collect();
        // The descriptors go with the first byte.
        let sent = self.send(head, &fds)?;
        self.write(&head[sent..])
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    pub(crate) fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let sent = self.send(bytes, &[])?;
            bytes = &bytes[sent..];
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Reader {
    socket: Arc<OwnedFd>,
    /// This side's writer, which a `Stop` ends too.
    writer: Weak<OwnedFd>,
    arrived: Vec<OwnedFd>,
}

impl Reader {
    /// Every read is a `recvmsg`: a plain `read` would drop descriptors.
    pub(crate) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(ROOM))];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let received = retry_on_intr(|| {
            recvmsg(
                &self.socket,
                &mut [IoSliceMut::new(buf)],
                &mut control,
                RECV_FLAGS,
            )
        })?;
        for message in control.drain() {
            if let RecvAncillaryMessage::ScmRights(fds) = message {
                for fd in fds {
                    if cfg!(not(target_os = "linux")) {
                        fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
                    }
                    self.arrived.push(fd);
                }
            }
        }
        if received.flags.contains(ReturnFlags::CTRUNC) || self.arrived.len() > MAX_HANDLES {
            self.arrived.clear();
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(received.bytes)
    }

    /// Descriptors travel beside the bytes, not in them.
    pub(crate) fn read_table(&mut self, _count: usize) -> io::Result<()> {
        Ok(())
    }

    /// The descriptors that have arrived since the last call.
    pub(crate) fn take(&mut self) -> Vec<OwnedFd> {
        std::mem::take(&mut self.arrived)
    }

    pub(crate) fn stop(&self) -> Stop {
        Stop([Arc::downgrade(&self.socket), self.writer.clone()])
    }
}

/// Both sockets of one side, without keeping either open.
#[derive(Clone, Debug)]
pub(crate) struct Stop([Weak<OwnedFd>; 2]);

impl Stop {
    pub(crate) fn stop(&self) {
        for socket in self.0.iter().filter_map(Weak::upgrade) {
            // Fails only when there is nothing left to end.
            let _ = shutdown(&socket, Shutdown::Both);
        }
    }
}

fn ends(read: OwnedFd, write: OwnedFd) -> (Writer, Reader) {
    let writer = Arc::new(write);
    let reader = Reader {
        socket: Arc::new(read),
        writer: Arc::downgrade(&writer),
        arrived: Vec::new(),
    };
    (Writer(writer), reader)
}

/// The child's sockets, the one it reads and the one it writes. They are held only here: the
/// closure in the `Command` sees them through a `Weak`, so the parent's copies close when the
/// `Share` does, however long the `Command` lives.
#[derive(Debug)]
pub(crate) struct ChildEnd {
    read: OwnedFd,
    write: OwnedFd,
}

/// A connected pair, close-on-exec, that raises no `SIGPIPE`.
fn stream_pair() -> io::Result<(OwnedFd, OwnedFd)> {
    #[cfg(target_os = "linux")]
    let flags = SocketFlags::CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = SocketFlags::empty();
    let pair = socketpair(AddressFamily::UNIX, SocketType::STREAM, flags, None)?;
    #[cfg(target_os = "macos")]
    for socket in [&pair.0, &pair.1] {
        fcntl_setfd(socket, FdFlags::CLOEXEC)?;
        sockopt::set_socket_nosigpipe(socket, true)?;
    }
    Ok(pair)
}

pub(crate) fn pair() -> io::Result<(Writer, Reader, ChildEnd)> {
    let (to_child, child_read) = stream_pair()?;
    let (from_child, child_write) = stream_pair()?;
    // Above the standard streams, which the spawn overwrites in the child before it runs.
    let child = ChildEnd {
        read: fcntl_dupfd_cloexec(&child_read, 3)?,
        write: fcntl_dupfd_cloexec(&child_write, 3)?,
    };
    let (writer, reader) = ends(from_child, to_child);
    Ok((writer, reader, child))
}

impl ChildEnd {
    pub(crate) fn share_with(self, command: &mut Command) -> Share {
        let end = Arc::new(self);
        let weak = Arc::downgrade(&end);
        // SAFETY: the closure runs in the forked child before `exec`. It upgrades a `Weak` (an
        // atomic count, never the last one dropped there) and calls `fcntl`, which is
        // async-signal-safe; it allocates nothing and takes no lock.
        unsafe {
            command.pre_exec(move || {
                // Gone once the share is finished: a later spawn gets nothing.
                if let Some(end) = weak.upgrade() {
                    fcntl_setfd(&end.read, FdFlags::empty())?;
                    fcntl_setfd(&end.write, FdFlags::empty())?;
                }
                Ok(())
            });
        }
        Share(end)
    }
}

#[derive(Debug)]
pub(crate) struct Share(Arc<ChildEnd>);

impl Share {
    pub(crate) fn handles(self, _child: &Child) -> Result<(Handle, Handle), ShareError> {
        let number = |fd: &OwnedFd| Handle::new(fd.as_raw_fd() as u64);
        Ok((number(&self.0.read), number(&self.0.write)))
    }
}

/// A descriptor this process inherited and has not taken: an open stream socket with close-on-exec
/// clear, which no descriptor std or this crate opens has.
fn inherited(handle: Handle) -> io::Result<i32> {
    let refused = |why| io::Error::new(io::ErrorKind::InvalidInput, why);
    let raw = i32::try_from(handle.get())
        .ok()
        .filter(|&raw| raw > 2)
        .ok_or_else(|| refused("not a channel's handle"))?;
    // SAFETY: the borrow only reads the descriptor's flags and socket type; a number that names
    // no open descriptor fails with `EBADF`.
    let borrowed = unsafe { BorrowedFd::borrow_raw(raw) };
    if fcntl_getfd(borrowed)?.contains(FdFlags::CLOEXEC) {
        return Err(refused("not an inherited descriptor, or opened already"));
    }
    if sockopt::socket_type(borrowed)? != SocketType::STREAM {
        return Err(refused("not a stream socket"));
    }
    Ok(raw)
}

/// Takes an `inherited` descriptor; setting close-on-exec marks the number as taken.
///
/// # Safety
///
/// `inherited` returned `raw`, and nothing has taken it since.
unsafe fn take(raw: i32) -> io::Result<OwnedFd> {
    // SAFETY: an open socket that was inheritable until this call: it came from the parent and
    // nothing in this process owns it.
    let socket = unsafe { OwnedFd::from_raw_fd(raw) };
    fcntl_setfd(&socket, FdFlags::CLOEXEC)?;
    Ok(socket)
}

/// Takes the two inherited sockets, both or neither.
pub(crate) fn open(read: Handle, write: Handle) -> io::Result<(Writer, Reader)> {
    static TAKING: Mutex<()> = Mutex::new(());
    let _taking = TAKING.lock().unwrap_or_else(PoisonError::into_inner);
    if read == write {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "one handle for both directions",
        ));
    }
    let (read, write) = (inherited(read)?, inherited(write)?);
    // SAFETY: both checked just now, distinct, and the lock keeps another `open` out.
    let (read, write) = unsafe { (take(read)?, take(write)?) };
    Ok(ends(read, write))
}
