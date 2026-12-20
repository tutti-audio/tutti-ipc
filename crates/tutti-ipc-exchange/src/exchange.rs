use std::fmt;
use std::process::Command;
use std::str::FromStr;
use std::time::{Duration, Instant};

use tutti_ipc_notify::{self as notify, Listener, Notifier};
use tutti_ipc_shm::{Handle, Region};

use crate::core::{self, Idle, Miss};
use crate::error::{
    CreateError, OpenError, ParseHandlesError, RecvTimeoutError, ReplyError, SendError, ShareError,
    TryRecvError,
};
use crate::layout::{Layout, REPLY_NOTIFY, REQUEST_NOTIFY};
use crate::region_mem::RegionMem;
use crate::types::{Request, RequesterCounters, ResponderCounters, Seq};

/// What a child needs to open the exchange its parent made: the region, the listening end of the
/// request channel and the notifying end of the reply channel, as the numbers of the handles it
/// inherited. Displays as `region:request listener:reply notifier`; [`FromStr`]
/// reads it back, so it travels as an argument or an environment variable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handles {
    region: Handle,
    request_listener: Handle,
    reply_notifier: Handle,
}

impl fmt::Display for Handles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.region, self.request_listener, self.reply_notifier
        )
    }
}

impl FromStr for Handles {
    type Err = ParseHandlesError;

    fn from_str(s: &str) -> Result<Handles, Self::Err> {
        let mut parts = s.split(':');
        let (Some(region), Some(request_listener), Some(reply_notifier), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ParseHandlesError::Parts);
        };
        Ok(Handles {
            region: region.parse()?,
            request_listener: request_listener.parse()?,
            reply_notifier: reply_notifier.parse()?,
        })
    }
}

/// A deadline for a timeout too long to add to the clock: a year.
fn deadline_in(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout)
        .or_else(|| now.checked_add(Duration::from_secs(365 * 24 * 60 * 60)))
        .unwrap_or(now)
}

/// Makes an exchange whose two ends are in this process, as [`std::sync::mpsc::channel`] makes a
/// channel. The ends may be moved to different threads. (For two processes, make a [`Requester`]
/// with [`Requester::create`] and open the other end in the child with [`Responder::open`].)
///
/// # Errors
///
/// [`CreateError`] when the system refuses the shared memory or a notification channel.
pub fn channel(layout: Layout) -> Result<(Requester, Responder), CreateError> {
    let region = Region::create(layout.region_len(), &layout.format())?;
    let (request_notifier, request_listener) = notify::channel(region.atomic_u32(REQUEST_NOTIFY)?)?;
    let (reply_notifier, reply_listener) = notify::channel(region.atomic_u32(REPLY_NOTIFY)?)?;
    let responder = core::Responder::new(
        RegionMem::new(region.clone(), layout)?,
        request_listener,
        reply_notifier,
        layout.shape(),
    );
    let requester = core::Requester::new(
        RegionMem::new(region, layout)?,
        request_notifier,
        reply_listener,
        layout.shape(),
    );
    Ok((
        Requester {
            core: requester,
            child: None,
        },
        Responder { core: responder },
    ))
}

/// The sending end: sends requests and collects their replies, each against a deadline.
///
/// [`send`](Requester::send) publishes a request and returns its [`Seq`]; one of the `recv` methods
/// then asks for the reply to that `Seq`. A request may have several outstanding at once (a
/// pipeline of up to `depth - 1`), and replies are asked for by number, so they need not be
/// collected in order.
///
/// The `recv` methods answer, in this order:
///
/// - the reply, if it is there: copied into the buffer, checked after the copy, and returned as the
///   number of bytes copied;
/// - [`Skipped`](RecvTimeoutError::Skipped) at once, if the responder has already answered a later
///   request without answering this one, or the ring went round and overwrote the reply: waiting
///   would only run out the deadline;
/// - [`Disconnected`](RecvTimeoutError::Disconnected) once the responder is dropped;
/// - otherwise they wait for a reply until the deadline and return
///   [`Timeout`](RecvTimeoutError::Timeout). That request is remembered: its reply, if it comes
///   later, is counted in [`counters`](Requester::counters)`.late`, and goes to no other request.
///
/// A deadline of "now" ([`try_recv`](Requester::try_recv), or `recv_deadline` with an instant
/// already past) takes whatever is there and never waits or enters the kernel. There is no mode:
/// a lockstep caller asks for the reply it just sent with a deadline a little before the next block;
/// a pipelined one sends block `n` and collects block `n - k` with "now".
///
/// A killed responder sets no flag: its requester sees [`Timeout`](RecvTimeoutError::Timeout)
/// until the deadline of every wait. Whether it is alive is for the caller to find out (the child
/// handle that spawned it).
///
/// None of these methods allocates or takes a lock.
#[derive(Debug)]
pub struct Requester {
    core: core::Requester<RegionMem, Notifier, Listener>,
    /// The ends the child opens, held until the requester is dropped so their handles stay valid
    /// for the child to inherit; `None` for an exchange made by [`channel`].
    child: Option<ChildEnds>,
}

/// The ends of the two notification channels that belong to the responder in a child process.
#[derive(Debug)]
struct ChildEnds {
    request_listener: Listener,
    reply_notifier: Notifier,
}

impl Requester {
    /// Makes the exchange a child process will open the other end of: a region and two notification channels.
    /// Share it with [`share_with`](Requester::share_with) before spawning the child.
    ///
    /// # Errors
    ///
    /// [`CreateError`] when the system refuses the shared memory or a notification channel.
    pub fn create(layout: Layout) -> Result<Requester, CreateError> {
        let region = Region::create(layout.region_len(), &layout.format())?;
        let (request_notifier, request_listener) =
            notify::channel(region.atomic_u32(REQUEST_NOTIFY)?)?;
        let (reply_notifier, reply_listener) = notify::channel(region.atomic_u32(REPLY_NOTIFY)?)?;
        Ok(Requester {
            core: core::Requester::new(
                RegionMem::new(region, layout)?,
                request_notifier,
                reply_listener,
                layout.shape(),
            ),
            child: Some(ChildEnds {
                request_listener,
                reply_notifier,
            }),
        })
    }

    /// Arranges for the child that `command` spawns to inherit the exchange, and returns the
    /// [`Handles`] to give the child (as an argument or a variable) for [`Responder::open`].
    ///
    /// See [`Region::share_with`] for what the child inherits and for how long.
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system refuses to make a handle inheritable.
    pub fn share_with(&self, command: &mut Command) -> Result<Handles, ShareError> {
        let Some(child) = &self.child else {
            return Err(ShareError::NotShareable);
        };
        Ok(Handles {
            region: self.core.mem().region().share_with(command)?,
            request_listener: child.request_listener.share_with(command)?,
            reply_notifier: child.reply_notifier.share_with(command)?,
        })
    }

    /// Starts a new epoch, for a replacement of the responder: call it before the replacement
    /// opens the exchange.
    ///
    /// Requests in flight are forgotten and sequence numbers start again from 1. The old
    /// responder, if it is still running, finds its [`recv`](Responder::recv_deadline) end with
    /// [`Disconnected`](std::sync::mpsc::RecvTimeoutError::Disconnected) and its
    /// [`reply`](Responder::reply) refused as [`Superseded`](ReplyError::Superseded); a reply it
    /// wrote before it noticed carries the old epoch and is ignored (and counted as
    /// [`stale`](RequesterCounters::stale)), even if its number is one the new epoch has reused.
    pub fn restart(&mut self) {
        self.core.restart();
    }

    /// Publishes `request` (at most [`Layout::request_len`] bytes) and notifies the responder. Never
    /// waits. If the ring is full the oldest slot is reused: the reply to the request that was in
    /// it reads as [`Skipped`](RecvTimeoutError::Skipped).
    ///
    /// # Errors
    ///
    /// [`SendError::TooLong`] for a longer request; [`SendError::Disconnected`] once the responder
    /// was dropped.
    pub fn send(&mut self, request: &[u8]) -> Result<Seq, SendError> {
        self.core.send(request)
    }

    /// Takes the reply to `seq` if it is there, copying it into `buf` (the first bytes, if `buf` is
    /// shorter) and returning the number of bytes copied. Never waits.
    ///
    /// # Errors
    ///
    /// [`TryRecvError::Empty`] if it is not there yet, [`TryRecvError::Skipped`] if it will not
    /// come, [`TryRecvError::Disconnected`] if the responder was dropped.
    pub fn try_recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, TryRecvError> {
        self.core.try_recv(seq, buf).map_err(|miss| match miss {
            Miss::NotYet => TryRecvError::Empty,
            Miss::Skipped => TryRecvError::Skipped,
            Miss::Disconnected => TryRecvError::Disconnected,
        })
    }

    /// Waits for the reply to `seq` for at most `timeout`; see [`Requester`] for what it answers.
    ///
    /// # Errors
    ///
    /// [`RecvTimeoutError`].
    pub fn recv_timeout(
        &mut self,
        seq: Seq,
        timeout: Duration,
        buf: &mut [u8],
    ) -> Result<usize, RecvTimeoutError> {
        self.recv_deadline(seq, deadline_in(timeout), buf)
    }

    /// Waits for the reply to `seq` until `deadline`; see [`Requester`] for what it answers. A
    /// deadline already past never waits.
    ///
    /// # Errors
    ///
    /// [`RecvTimeoutError`].
    pub fn recv_deadline(
        &mut self,
        seq: Seq,
        deadline: Instant,
        buf: &mut [u8],
    ) -> Result<usize, RecvTimeoutError> {
        self.core
            .recv_deadline(seq, deadline, buf)
            .map_err(|miss| match miss {
                Miss::NotYet => RecvTimeoutError::Timeout,
                Miss::Skipped => RecvTimeoutError::Skipped,
                Miss::Disconnected => RecvTimeoutError::Disconnected,
            })
    }

    /// Returns what this requester has lost and discarded.
    #[must_use]
    pub fn counters(&self) -> RequesterCounters {
        self.core.counters()
    }
}

/// The answering end: takes requests and replies to them.
///
/// A responder takes the newest request that has arrived and passes over older ones (counted in
/// [`Request::skipped`] and [`counters`](Responder::counters)): an answer to a request the
/// requester has stopped waiting for is wasted work. Its errors are std's: a receive that finds
/// nothing is [`Empty`](std::sync::mpsc::TryRecvError::Empty) or
/// [`Timeout`](std::sync::mpsc::RecvTimeoutError::Timeout), and one whose requester was dropped
/// (or, after a [`restart`](Requester::restart), whose epoch ended) is `Disconnected`.
///
/// None of these methods allocates or takes a lock.
#[derive(Debug)]
pub struct Responder {
    core: core::Responder<RegionMem, Notifier, Listener>,
}

impl Responder {
    /// Opens the exchange a parent made, from the [`Handles`] its [`Requester::share_with`]
    /// returned. `layout` must equal the parent's. A responder opened after a
    /// [`Requester::restart`] belongs to the new epoch.
    ///
    /// # Errors
    ///
    /// [`OpenError`] when the handles are not an exchange of this layout.
    pub fn open(handles: Handles, layout: Layout) -> Result<Responder, OpenError> {
        let region = Region::open(handles.region, &layout.format())?;
        let request_listener =
            Listener::open(region.atomic_u32(REQUEST_NOTIFY)?, handles.request_listener)?;
        let reply_notifier =
            Notifier::open(region.atomic_u32(REPLY_NOTIFY)?, handles.reply_notifier)?;
        Ok(Responder {
            core: core::Responder::new(
                RegionMem::new(region, layout)?,
                request_listener,
                reply_notifier,
                layout.shape(),
            ),
        })
    }

    /// Takes the newest request if one has arrived, copying it into `buf` (the first bytes, if
    /// `buf` is shorter). Never waits.
    ///
    /// # Errors
    ///
    /// [`TryRecvError::Empty`](std::sync::mpsc::TryRecvError::Empty) if there is none,
    /// `Disconnected` if the requester was dropped or a restart superseded this responder.
    pub fn try_recv(&mut self, buf: &mut [u8]) -> Result<Request, std::sync::mpsc::TryRecvError> {
        self.core.try_recv(buf).map_err(|idle| match idle {
            Idle::NotYet => std::sync::mpsc::TryRecvError::Empty,
            Idle::Disconnected => std::sync::mpsc::TryRecvError::Disconnected,
        })
    }

    /// Waits for a request for at most `timeout`.
    ///
    /// # Errors
    ///
    /// [`RecvTimeoutError::Timeout`](std::sync::mpsc::RecvTimeoutError::Timeout) or `Disconnected`.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
        buf: &mut [u8],
    ) -> Result<Request, std::sync::mpsc::RecvTimeoutError> {
        self.recv_deadline(deadline_in(timeout), buf)
    }

    /// Waits for a request until `deadline`. A deadline already past never waits.
    ///
    /// # Errors
    ///
    /// [`RecvTimeoutError::Timeout`](std::sync::mpsc::RecvTimeoutError::Timeout) or `Disconnected`.
    pub fn recv_deadline(
        &mut self,
        deadline: Instant,
        buf: &mut [u8],
    ) -> Result<Request, std::sync::mpsc::RecvTimeoutError> {
        self.core
            .recv_deadline(deadline, buf)
            .map_err(|idle| match idle {
                Idle::NotYet => std::sync::mpsc::RecvTimeoutError::Timeout,
                Idle::Disconnected => std::sync::mpsc::RecvTimeoutError::Disconnected,
            })
    }

    /// Answers request `seq` with `reply` (at most [`Layout::reply_len`] bytes) and notifies the
    /// requester. Never waits.
    ///
    /// # Errors
    ///
    /// [`ReplyError::TooLong`], [`ReplyError::Superseded`] after a restart,
    /// [`ReplyError::Disconnected`] once the requester was dropped.
    pub fn reply(&mut self, seq: Seq, reply: &[u8]) -> Result<(), ReplyError> {
        self.core.reply(seq, reply)
    }

    /// Returns what this responder has passed over and discarded.
    #[must_use]
    pub fn counters(&self) -> ResponderCounters {
        self.core.counters()
    }
}
