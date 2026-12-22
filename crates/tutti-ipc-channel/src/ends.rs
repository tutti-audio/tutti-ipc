//! The four ends and the message format: an 8-byte head (the length and the number of handles,
//! both little-endian `u32`), then on Windows the handle values (`u64` each; on Unix the
//! descriptors travel beside the head), then the bytes.

use std::io;

use tutti_ipc_shm::OwnedHandle;

use crate::error::{RecvError, SendError};
use crate::share::{ChildEnd, Handles};
use crate::sys;

/// The most handles one message can carry.
pub const MAX_HANDLES: usize = 16;

const HEAD: usize = 8;

/// Makes a channel: the parent's sender and receiver, and the child's end to share with the child
/// it spawns. `max_len` is the longest message the parent's receiver takes.
///
/// # Errors
///
/// When the system refuses the sockets or pipes.
pub fn channel(max_len: usize) -> io::Result<(HandleSender, Receiver, ChildEnd)> {
    let (writer, reader, child) = sys::pair()?;
    Ok((
        HandleSender(Out::new(writer)),
        Receiver(In::new(reader, max_len)),
        ChildEnd(child),
    ))
}

/// Opens the child's end from the [`Handles`] the parent sent. `max_len` is the longest message
/// the receiver takes.
///
/// Call it once, in the child the handles were made for, before the child starts any process. It
/// takes the handles: they close when the sender and the receiver are dropped.
///
/// # Errors
///
/// When the numbers are not the channel's handles in this process, or were opened already.
pub fn open(handles: Handles, max_len: usize) -> io::Result<(Sender, HandleReceiver)> {
    let (writer, reader) = sys::open(handles.first, handles.second)?;
    Ok((
        Sender(Out::new(writer)),
        HandleReceiver(In::new(reader, max_len)),
    ))
}

/// The parent's sender: bytes, and handles for the child.
#[derive(Debug)]
pub struct HandleSender(Out);

impl HandleSender {
    /// Sends one message, blocking until it is written.
    ///
    /// # Errors
    ///
    /// See [`SendError`].
    pub fn send(&mut self, message: &[u8]) -> Result<(), SendError> {
        self.0.send(message, &[])
    }

    /// Sends one message with `handles`, which arrive as handles of the child's own with exactly
    /// this message, such as those of
    /// [`Requester::try_clone_to_owned`](https://docs.rs/tutti-ipc-exchange). The caller keeps
    /// its handles and may drop them once this returns.
    ///
    /// On Windows, call it after [`Share::handles`](crate::Share::handles), which names the child.
    ///
    /// # Errors
    ///
    /// See [`SendError`].
    pub fn send_with_handles(
        &mut self,
        message: &[u8],
        handles: &[OwnedHandle],
    ) -> Result<(), SendError> {
        self.0.send(message, handles)
    }
}

/// The child's sender: bytes only.
#[derive(Debug)]
pub struct Sender(Out);

impl Sender {
    /// Sends one message, blocking until it is written.
    ///
    /// # Errors
    ///
    /// See [`SendError`].
    pub fn send(&mut self, message: &[u8]) -> Result<(), SendError> {
        self.0.send(message, &[])
    }
}

/// The parent's receiver: bytes only.
#[derive(Debug)]
pub struct Receiver(In);

impl Receiver {
    /// Blocks for one message and puts its bytes in `message`, replacing what is there and
    /// reusing its allocation. On an error `message` is left empty.
    ///
    /// # Errors
    ///
    /// See [`RecvError`].
    pub fn recv(&mut self, message: &mut Vec<u8>) -> Result<(), RecvError> {
        self.0.recv(message, 0).map(drop)
    }

    /// A handle that ends this side's waits from another thread.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.0.reader.stop())
    }
}

/// The child's receiver: bytes and the handles sent with them.
#[derive(Debug)]
pub struct HandleReceiver(In);

impl HandleReceiver {
    /// Blocks for one message, puts its bytes in `message` as [`Receiver::recv`] does, and returns
    /// the handles sent with it, in the order they were sent. They are not inherited by processes
    /// this one starts.
    ///
    /// # Errors
    ///
    /// See [`RecvError`].
    pub fn recv(&mut self, message: &mut Vec<u8>) -> Result<Vec<OwnedHandle>, RecvError> {
        self.0.recv(message, MAX_HANDLES)
    }

    /// A handle that ends this side's waits from another thread.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.0.reader.stop())
    }
}

/// Ends one side's `send` and `recv`, also those blocked in other threads.
///
/// It does not keep the channel open.
#[derive(Clone, Debug)]
pub struct ShutdownHandle(sys::Stop);

impl ShutdownHandle {
    /// Shuts this side down, both directions. A blocked `recv` or `send` returns, and later ones
    /// do not wait: they end in `Disconnected` (a `recv` that had part of a message, in
    /// [`Truncated`](RecvError::Truncated)). What was not yet received may be lost. Whether the
    /// peer sees it before the sender and receiver are dropped depends on the system.
    pub fn shutdown(&self) {
        self.0.stop();
    }
}

#[derive(Debug)]
struct Out {
    writer: sys::Writer,
    /// A message stopped part way: the peer can no longer tell where the next one starts.
    broken: bool,
}

impl Out {
    fn new(writer: sys::Writer) -> Out {
        Out {
            writer,
            broken: false,
        }
    }

    fn send(&mut self, message: &[u8], handles: &[OwnedHandle]) -> Result<(), SendError> {
        if self.broken {
            return Err(SendError::Disconnected);
        }
        if handles.len() > MAX_HANDLES {
            return Err(SendError::TooManyHandles {
                count: handles.len(),
            });
        }
        let len =
            u32::try_from(message.len()).map_err(|_| SendError::TooLong { len: message.len() })?;
        let mut head = [0; HEAD];
        head[..4].copy_from_slice(&len.to_le_bytes());
        head[4..].copy_from_slice(&(handles.len() as u32).to_le_bytes());
        let failed = |error: io::Error| match error.kind() {
            io::ErrorKind::BrokenPipe => SendError::Disconnected,
            _ => SendError::Io(error),
        };
        // A head that fails for another reason than the peer wrote nothing.
        self.writer.write_head(&head, handles).map_err(|error| {
            self.broken = error.kind() == io::ErrorKind::BrokenPipe;
            failed(error)
        })?;
        self.writer.write(message).map_err(|error| {
            self.broken = true;
            failed(error)
        })
    }
}

#[derive(Debug)]
struct In {
    reader: sys::Reader,
    max_len: usize,
    finished: bool,
}

impl In {
    fn new(reader: sys::Reader, max_len: usize) -> In {
        In {
            reader,
            max_len,
            finished: false,
        }
    }

    fn recv(
        &mut self,
        message: &mut Vec<u8>,
        max_handles: usize,
    ) -> Result<Vec<OwnedHandle>, RecvError> {
        message.clear();
        if self.finished {
            return Err(RecvError::Disconnected);
        }
        let result = self.message(message, max_handles);
        if let Err(error) = &result {
            message.clear();
            if !matches!(error, RecvError::TooLong { .. }) {
                self.finished = true;
                drop(self.reader.take());
            }
        }
        result
    }

    fn message(
        &mut self,
        message: &mut Vec<u8>,
        max_handles: usize,
    ) -> Result<Vec<OwnedHandle>, RecvError> {
        let mut head = [0; HEAD];
        self.fill(&mut head, true)?;
        let [a, b, c, d, e, f, g, h] = head;
        let len = u32::from_le_bytes([a, b, c, d]) as usize;
        let count = u32::from_le_bytes([e, f, g, h]) as usize;
        if count > max_handles {
            return Err(RecvError::Malformed);
        }
        self.reader.read_table(count).map_err(failed)?;
        if len > self.max_len {
            let mut scratch = [0; 4096];
            let mut left = len;
            while left > 0 {
                let n = left.min(scratch.len());
                self.fill(&mut scratch[..n], false)?;
                left -= n;
            }
        } else {
            message.resize(len, 0);
            self.fill(message, false)?;
        }
        let handles = self.reader.take();
        if handles.len() != count {
            return Err(RecvError::Malformed);
        }
        if len > self.max_len {
            return Err(RecvError::TooLong {
                len,
                max: self.max_len,
            });
        }
        Ok(handles)
    }

    /// Fills `buf`. End of file is `Disconnected` before the first byte of a message and
    /// `Truncated` after it.
    fn fill(&mut self, buf: &mut [u8], starts_message: bool) -> Result<(), RecvError> {
        let mut done = 0;
        while done < buf.len() {
            match self.reader.read(&mut buf[done..]).map_err(failed)? {
                0 if starts_message && done == 0 => return Err(RecvError::Disconnected),
                0 => return Err(RecvError::Truncated),
                n => done += n,
            }
        }
        Ok(())
    }
}

fn failed(error: io::Error) -> RecvError {
    match error.kind() {
        io::ErrorKind::InvalidData => RecvError::Malformed,
        io::ErrorKind::UnexpectedEof => RecvError::Truncated,
        _ => RecvError::Io(error),
    }
}
