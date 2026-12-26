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

/// Creates a channel: the parent's sender and receiver, and the end to give to a child.
///
/// `max_len` is the longest message, in bytes, that the parent's receiver accepts.
///
/// # Errors
///
/// Returns the system's error if it refuses the sockets or pipes.
///
/// # Examples
///
/// With no child to take the other end, both ways are disconnected. This runs in one process:
///
/// ```
/// use tutti_ipc_channel::{RecvError, SendError, channel};
///
/// let (mut sender, mut receiver, child_end) = channel(1024)?;
/// drop(child_end);
///
/// assert!(matches!(sender.send(b"anyone?"), Err(SendError::Disconnected)));
/// let mut message = Vec::new();
/// assert!(matches!(receiver.recv(&mut message), Err(RecvError::Disconnected)));
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn channel(max_len: usize) -> io::Result<(HandleSender, Receiver, ChildEnd)> {
    let (writer, reader, child) = sys::pair()?;
    Ok((
        HandleSender(Out::new(writer)),
        Receiver(In::new(reader, max_len)),
        ChildEnd(child),
    ))
}

/// Opens, in a child process, its end of the channel.
///
/// `handles` are the numbers the parent sent. `max_len` is the longest message, in bytes, that the
/// receiver accepts.
///
/// Call it once, in the child the numbers were made for, before the child starts any process. It
/// takes the handles: they are closed when the sender and the receiver are dropped.
///
/// # Errors
///
/// Returns an error if the numbers are not the channel's handles in this process, or were opened
/// already.
///
/// # Examples
///
/// ```no_run
/// use tutti_ipc_channel::{Handles, open};
///
/// let mut line = String::new();
/// std::io::stdin().read_line(&mut line)?;
/// let (sender, receiver) = open(line.trim().parse::<Handles>()?, 1 << 20)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn open(handles: Handles, max_len: usize) -> io::Result<(Sender, HandleReceiver)> {
    let (writer, reader) = sys::open(handles.read, handles.write)?;
    Ok((
        Sender(Out::new(writer)),
        HandleReceiver(In::new(reader, max_len)),
    ))
}

/// The parent's sender. It sends bytes, and can send handles with them.
///
/// See [`send`](HandleSender::send) for an example.
#[derive(Debug)]
pub struct HandleSender(Out);

impl HandleSender {
    /// Sends one message, waiting until it is written.
    ///
    /// # Errors
    ///
    /// Returns a [`SendError`]; its variants list the cases.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tutti_ipc_channel::{HandleSender, SendError};
    ///
    /// fn greet(sender: &mut HandleSender) -> Result<(), SendError> {
    ///     sender.send(b"load kick.wav")?;
    ///     sender.send(b"play") // arrives second
    /// }
    /// ```
    pub fn send(&mut self, message: &[u8]) -> Result<(), SendError> {
        self.0.send(message, &[])
    }

    /// Sends one message with `handles`, waiting until it is written.
    ///
    /// They arrive with exactly this message, as handles of the child's own. An example is the
    /// handles that `tutti-ipc-exchange` gives for a second exchange. You keep yours, and may drop
    /// them once this returns.
    ///
    /// # Errors
    ///
    /// Returns a [`SendError`]; its variants list the cases.
    ///
    /// # Platform-specific behavior
    ///
    /// On Unix the handles travel as `SCM_RIGHTS`. On Windows they are duplicated into the child
    /// (`DuplicateHandle`), so call this after [`Share::handles`](crate::Share::handles), which
    /// says which process the child is.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tutti_ipc_channel::{HandleSender, OwnedHandle, SendError};
    ///
    /// fn hand_over(sender: &mut HandleSender, file: OwnedHandle) -> Result<(), SendError> {
    ///     sender.send_with_handles(b"your input file", &[file])
    /// }
    /// ```
    pub fn send_with_handles(
        &mut self,
        message: &[u8],
        handles: &[OwnedHandle],
    ) -> Result<(), SendError> {
        self.0.send(message, handles)
    }
}

/// The child's sender. It sends bytes only.
///
/// See [`send`](Sender::send) for an example.
#[derive(Debug)]
pub struct Sender(Out);

impl Sender {
    /// Sends one message, waiting until it is written.
    ///
    /// # Errors
    ///
    /// Returns a [`SendError`]; its variants list the cases.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tutti_ipc_channel::{SendError, Sender};
    ///
    /// fn report(sender: &mut Sender) -> Result<(), SendError> {
    ///     sender.send(b"loaded")
    /// }
    /// ```
    pub fn send(&mut self, message: &[u8]) -> Result<(), SendError> {
        self.0.send(message, &[])
    }
}

/// The parent's receiver. It receives bytes only.
///
/// See [`recv`](Receiver::recv) for an example.
#[derive(Debug)]
pub struct Receiver(In);

impl Receiver {
    /// Waits for one message and puts its bytes in `message`.
    ///
    /// What was in `message` is replaced, and its allocation is reused. On an error `message` is
    /// left empty.
    ///
    /// # Errors
    ///
    /// Returns a [`RecvError`]; its variants list the cases.
    ///
    /// # Examples
    ///
    /// Receive until the child is gone:
    ///
    /// ```no_run
    /// use tutti_ipc_channel::{RecvError, Receiver};
    ///
    /// fn read_all(receiver: &mut Receiver) -> Result<(), RecvError> {
    ///     let mut message = Vec::new();
    ///     loop {
    ///         match receiver.recv(&mut message) {
    ///             Ok(()) => println!("{} bytes", message.len()),
    ///             Err(RecvError::Disconnected) => return Ok(()),
    ///             Err(error) => return Err(error),
    ///         }
    ///     }
    /// }
    /// ```
    pub fn recv(&mut self, message: &mut Vec<u8>) -> Result<(), RecvError> {
        self.0.recv(message, 0).map(drop)
    }

    /// Returns a handle that ends this side's waits from another thread.
    ///
    /// See [`ShutdownHandle`] for an example.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.0.reader.stop())
    }
}

/// The child's receiver. It receives bytes, and the handles sent with them.
///
/// See [`recv`](HandleReceiver::recv) for an example.
#[derive(Debug)]
pub struct HandleReceiver(In);

impl HandleReceiver {
    /// Waits for one message, puts its bytes in `message` and returns its handles.
    ///
    /// `message` is treated as by [`Receiver::recv`]. The handles are in the order they were sent,
    /// and processes this one starts do not inherit them.
    ///
    /// # Errors
    ///
    /// Returns a [`RecvError`]; its variants list the cases.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tutti_ipc_channel::{HandleReceiver, RecvError};
    ///
    /// fn next(receiver: &mut HandleReceiver) -> Result<(), RecvError> {
    ///     let mut message = Vec::new();
    ///     let handles = receiver.recv(&mut message)?;
    ///     println!("{} bytes and {} handles", message.len(), handles.len());
    ///     Ok(())
    /// }
    /// ```
    pub fn recv(&mut self, message: &mut Vec<u8>) -> Result<Vec<OwnedHandle>, RecvError> {
        self.0.recv(message, MAX_HANDLES)
    }

    /// Returns a handle that ends this side's waits from another thread.
    ///
    /// See [`ShutdownHandle`] for an example.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.0.reader.stop())
    }
}

/// Ends one side's `send` and `recv`, also those waiting in other threads.
///
/// Use it for a child that has hung or is about to be killed. It does not keep the channel open.
///
/// # Examples
///
/// ```
/// use tutti_ipc_channel::{RecvError, channel};
///
/// let (_sender, mut receiver, _child_end) = channel(1024)?;
/// let shutdown = receiver.shutdown_handle();
/// let thread = std::thread::spawn(move || receiver.recv(&mut Vec::new()));
/// shutdown.shutdown();
/// assert!(matches!(thread.join().unwrap(), Err(RecvError::Disconnected)));
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Clone, Debug)]
pub struct ShutdownHandle(sys::Stop);

impl ShutdownHandle {
    /// Shuts this side down, in both directions.
    ///
    /// A waiting `recv` or `send` returns, and later ones do not wait. They return `Disconnected`,
    /// except that a `recv` that had part of a message returns [`Truncated`](RecvError::Truncated).
    /// What was not yet received may be lost. Whether the other side notices before this side's
    /// sender and receiver are dropped depends on the system.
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
