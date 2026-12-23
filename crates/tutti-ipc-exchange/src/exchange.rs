use std::fmt;
use std::process::{Child, Command};
use std::str::FromStr;
use std::time::{Duration, Instant};

use tutti_ipc_notify::{self as notify, Listener, Notifier};
use tutti_ipc_shm::{Handle, OwnedHandle, Region, Share as RegionShare};

use crate::core::{self, Idle, Miss};
use crate::error::{
    CreateError, OpenError, ParseHandlesError, RecvReplyError, RecvReplyTimeoutError, ReplyError,
    SendError, ShareError, TryRecvReplyError,
};
use crate::layout::{
    CHILD_ASKS, Layout, PARENT_ASKS, REPLY_NOTIFY, REQUEST_NOTIFY, REQUESTER_OPENED,
};
use crate::region_mem::RegionMem;
use crate::sync::{Arc, Ordering};
use crate::types::{Received, RequesterCounts, ResponderCounts, Seq};

/// What a child needs to open the exchange its parent made: the numbers of the region, of the
/// listening end of the channel the child waits on and of the notifying end of the one it
/// notifies, in the child's own handle table. A notification end has no number on Linux and macOS
/// (`None`; the word in the region is all it needs). Displays as `region:listener:notifier`, `-`
/// for none; [`FromStr`] reads it back, so it travels as a line of text.
///
/// The handles are for [`Responder::open`] if the parent asks ([`Requester::share_with`] gave
/// them), and for [`Requester::open`] if the child asks ([`Responder::share_with`] did).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handles {
    region: Handle,
    listener: Option<Handle>,
    notifier: Option<Handle>,
}

fn show(handle: Option<Handle>) -> String {
    handle.map_or_else(|| "-".to_owned(), |handle| handle.to_string())
}

fn read(text: &str) -> Result<Option<Handle>, std::num::ParseIntError> {
    if text == "-" {
        return Ok(None);
    }
    text.parse().map(Some)
}

impl fmt::Display for Handles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.region,
            show(self.listener),
            show(self.notifier)
        )
    }
}

impl FromStr for Handles {
    type Err = ParseHandlesError;

    fn from_str(s: &str) -> Result<Handles, Self::Err> {
        let mut parts = s.split(':');
        let (Some(region), Some(listener), Some(notifier), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ParseHandlesError::Parts);
        };
        Ok(Handles {
            region: region.parse()?,
            listener: read(listener)?,
            notifier: read(notifier)?,
        })
    }
}

/// An exchange on its way to a child process: made by [`Requester::share_with`] or
/// [`Responder::share_with`] before the spawn, finished by [`handles`](Share::handles) after it.
/// See [`tutti_ipc_shm::Share`] for what each system does with it.
#[must_use = "a Share has no effect until `handles` is called after the spawn"]
#[derive(Debug)]
pub struct Share {
    region: RegionShare,
    listener: Option<RegionShare>,
    notifier: Option<RegionShare>,
}

impl Share {
    /// Gives the spawned `child` the exchange and returns the [`Handles`] to send it (as a line on
    /// its standard input, say) for [`Responder::open`] or [`Requester::open`].
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system refuses to give the child a handle (Windows).
    pub fn handles(self, child: &Child) -> Result<Handles, ShareError> {
        let end = |share: Option<RegionShare>| {
            share
                .map(|share| share.handle(child))
                .transpose()
                .map_err(ShareError::from)
        };
        Ok(Handles {
            region: self.region.handle(child)?,
            listener: end(self.listener)?,
            notifier: end(self.notifier)?,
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

/// The ends of the two notification channels that belong to the other end, in a child process:
/// what it waits on and what it notifies. Held until this end is dropped, so their handles stay
/// valid for the child to inherit.
#[derive(Debug)]
struct ChildEnds {
    listener: Listener,
    notifier: Notifier,
}

impl ChildEnds {
    fn share_with(&self, region: &Region, command: &mut Command) -> Result<Share, ShareError> {
        Ok(Share {
            region: region.share_with(command)?,
            listener: self.listener.share()?,
            notifier: self.notifier.share()?,
        })
    }

    /// The region, then the listener's and the notifier's events where the system has them.
    fn try_clone_to_owned(&self, region: &Region) -> Result<Vec<OwnedHandle>, ShareError> {
        let region = region.try_clone_to_owned();
        let mut handles = vec![region.map_err(tutti_ipc_shm::ShareError::from)?];
        for event in [
            self.listener.try_clone_to_owned(),
            self.notifier.try_clone_to_owned(),
        ] {
            handles.extend(event.map_err(tutti_ipc_notify::ShareError::from)?);
        }
        Ok(handles)
    }
}

/// The exchange as its creator makes it: the region and both notification channels.
struct Created {
    region: Region,
    request_notifier: Notifier,
    request_listener: Listener,
    reply_notifier: Notifier,
    reply_listener: Listener,
}

impl Created {
    fn new(layout: Layout, magic: [u8; 8]) -> Result<Created, CreateError> {
        let region = Region::create(layout.region_len(), &layout.format(magic))?;
        let (request_notifier, request_listener) =
            notify::channel(region.atomic_u32(REQUEST_NOTIFY)?)?;
        let (reply_notifier, reply_listener) = notify::channel(region.atomic_u32(REPLY_NOTIFY)?)?;
        Ok(Created {
            region,
            request_notifier,
            request_listener,
            reply_notifier,
            reply_listener,
        })
    }
}

/// The exchange as a child opens it: the region, the listener of the channel it waits on (at
/// `waits_on` in the region) and the notifier of the one it notifies (at `notifies`).
struct Opened {
    region: Region,
    listener: Listener,
    notifier: Notifier,
}

impl Opened {
    fn inherited(
        handles: Handles,
        layout: Layout,
        magic: [u8; 8],
        waits_on: usize,
        notifies: usize,
    ) -> Result<Opened, OpenError> {
        let region = Region::open(handles.region, &layout.format(magic))?;
        let listener = Listener::open(region.atomic_u32(waits_on)?, handles.listener)?;
        let notifier = Notifier::open(region.atomic_u32(notifies)?, handles.notifier)?;
        Ok(Opened {
            region,
            listener,
            notifier,
        })
    }

    fn owned(
        handles: Vec<OwnedHandle>,
        layout: Layout,
        magic: [u8; 8],
        waits_on: usize,
        notifies: usize,
    ) -> Result<Opened, OpenError> {
        let found = handles.len();
        if found != 1 && found != 3 {
            return Err(OpenError::Handles { found });
        }
        let mut handles = handles.into_iter();
        let region = handles.next().ok_or(OpenError::Handles { found })?;
        let region = Region::open_owned(region, &layout.format(magic))?;
        let listener = Listener::open_owned(region.atomic_u32(waits_on)?, handles.next())?;
        let notifier = Notifier::open_owned(region.atomic_u32(notifies)?, handles.next())?;
        Ok(Opened {
            region,
            listener,
            notifier,
        })
    }
}

/// Ends the waits of the [`Requester`] or [`Responder`] it was taken from: for the thread that sees
/// the other end's process exit, which the end itself cannot, or that wants the end to stop.
///
/// [`disconnect`](DisconnectHandle::disconnect) makes the end's present wait, and every later one,
/// end at once with `Disconnected`, as if the other end had been dropped:
///
/// - a requester's [`send`](Requester::send) refuses with [`SendError::Disconnected`]; a reply
///   already made is still delivered.
/// - a responder takes no further request, not even one already sent, and its
///   [`reply`](Responder::reply) refuses with [`ReplyError::Disconnected`].
///
/// It changes nothing the other process sees.
///
/// A requester's handle speaks of the responder the requester had when the handle was taken.
/// [`restart`](Requester::restart) (and [`restart_reclaiming`](Requester::restart_reclaiming)) is
/// for its replacement: the requester waits again, and an old handle, however late it is used, does
/// nothing to the new epoch. Take a new one for the replacement.
///
/// A handle can be cloned and sent to other threads, and may outlive the end.
/// [`disconnect`](DisconnectHandle::disconnect) never allocates, waits or takes a lock.
#[derive(Clone, Debug)]
pub struct DisconnectHandle {
    core: core::Disconnect<Arc<Notifier>>,
}

impl DisconnectHandle {
    /// Declares the other end gone and wakes this one.
    pub fn disconnect(&self) {
        self.core.disconnect();
    }
}

/// Makes an exchange whose two ends are in this process, as [`std::sync::mpsc::channel`] makes a
/// channel. The ends may be moved to different threads. (For two processes, make a [`Requester`]
/// with [`Requester::create`] and open the other end in the child with [`Responder::open`].)
///
/// # Errors
///
/// [`CreateError`] when the system refuses the shared memory or a notification channel.
pub fn channel(layout: Layout) -> Result<(Requester, Responder), CreateError> {
    let ends = Created::new(layout, PARENT_ASKS)?;
    let responder_wake = ends.request_listener.try_notifier();
    let requester_wake = ends.reply_listener.try_notifier();
    let responder = core::Responder::new(
        RegionMem::new(ends.region.clone(), layout)?,
        ends.request_listener,
        ends.reply_notifier,
        layout.shape(),
    );
    let requester = core::Requester::new(
        RegionMem::new(ends.region, layout)?,
        ends.request_notifier,
        ends.reply_listener,
        layout.shape(),
    );
    Ok((
        Requester {
            core: requester,
            wake: Arc::new(requester_wake.map_err(tutti_ipc_notify::CreateError::from)?),
            child: None,
            opened_in_child: false,
        },
        Responder {
            core: responder,
            wake: Arc::new(responder_wake.map_err(tutti_ipc_notify::CreateError::from)?),
            child: None,
        },
    ))
}

/// The sending end: sends requests and collects their replies.
///
/// Either process may have it. A parent that asks makes it with [`create`](Requester::create) and
/// the child answers ([`Responder::open`]). A child that asks opens it with
/// [`open`](Requester::open) from a parent that answers ([`Responder::create`]).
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
/// - [`Skipped`](RecvReplyTimeoutError::Skipped) at once, if the responder has already answered a later
///   request without answering this one, or the ring went round and overwrote the reply: waiting
///   would only run out the deadline;
/// - [`Disconnected`](RecvReplyTimeoutError::Disconnected) once the responder is dropped or
///   [disconnected](DisconnectHandle);
/// - otherwise they wait for a reply until the deadline and return
///   [`Timeout`](RecvReplyTimeoutError::Timeout). That request is remembered: its reply, if it comes
///   later, is counted in [`counts`](Requester::counts)`.late`, and goes to no other request.
///
/// A deadline of "now" ([`try_recv`](Requester::try_recv), or `recv_deadline` with an instant
/// already past) takes whatever is there and never waits or enters the kernel. There is no mode:
/// a lockstep caller asks for the reply it just sent with a deadline a little before the next block;
/// a pipelined one sends block `n` and collects block `n - k` with "now".
///
/// [`recv`](Requester::recv) waits with no deadline, and answers the same otherwise.
///
/// A killed responder sets no flag: by itself its requester sees
/// [`Timeout`](RecvReplyTimeoutError::Timeout) until the deadline of every wait, and
/// [`recv`](Requester::recv) does not return. Whether it is alive is for the caller to find out (a
/// parent from the child handle that spawned it, a child from the pipe or
/// [channel](https://docs.rs/tutti-ipc-channel) it has from its parent, which ends when the parent
/// does); the thread that does ends the waits with a [`DisconnectHandle`]. A caller that uses
/// `recv` has such a thread.
///
/// None of the methods that send or receive allocates or takes a lock.
#[derive(Debug)]
pub struct Requester {
    core: core::Requester<RegionMem, Notifier, Listener>,
    /// Notifies `core`'s own reply listener.
    wake: Arc<Notifier>,
    /// The ends a child's responder opens; `None` for an exchange made by [`channel`] and for a
    /// requester a child opened.
    child: Option<ChildEnds>,
    /// The exchange's creator, and so its responder, is the parent process.
    opened_in_child: bool,
}

impl Requester {
    /// Makes an exchange this process asks on and a child process will answer on: a region and two
    /// notification channels. Share it with [`share_with`](Requester::share_with) before spawning
    /// the child. (For a child that asks, see [`Responder::create`].)
    ///
    /// # Errors
    ///
    /// [`CreateError`] when the system refuses the shared memory or a notification channel.
    pub fn create(layout: Layout) -> Result<Requester, CreateError> {
        let ends = Created::new(layout, PARENT_ASKS)?;
        let wake = ends.reply_listener.try_notifier();
        Ok(Requester {
            wake: Arc::new(wake.map_err(tutti_ipc_notify::CreateError::from)?),
            core: core::Requester::new(
                RegionMem::new(ends.region, layout)?,
                ends.request_notifier,
                ends.reply_listener,
                layout.shape(),
            ),
            child: Some(ChildEnds {
                listener: ends.request_listener,
                notifier: ends.reply_notifier,
            }),
            opened_in_child: false,
        })
    }

    /// Opens, in a child, the exchange its parent made with [`Responder::create`], from the
    /// [`Handles`] the parent's [`Responder::share_with`] returned. `layout` must equal the
    /// parent's.
    ///
    /// An exchange has one requester in its life: a child that replaces one that opened it needs
    /// an exchange of its own.
    ///
    /// # Errors
    ///
    /// [`OpenError::Opened`] if a requester opened this exchange before, otherwise [`OpenError`]
    /// when the handles are not an exchange of this layout that the child asks on.
    pub fn open(handles: Handles, layout: Layout) -> Result<Requester, OpenError> {
        let ends = Opened::inherited(handles, layout, CHILD_ASKS, REPLY_NOTIFY, REQUEST_NOTIFY)?;
        Requester::over(ends, layout)
    }

    /// As [`open`](Requester::open), for a child that was already running: from the owned handles
    /// the parent's [`Responder::try_clone_to_owned`] returned, received in a message. They are the
    /// requester's from here on, as [`Responder::open_owned`] takes its own.
    ///
    /// # Errors
    ///
    /// [`OpenError::Handles`] for a list of another length than an exchange's, otherwise as
    /// [`open`](Requester::open).
    pub fn open_owned(handles: Vec<OwnedHandle>, layout: Layout) -> Result<Requester, OpenError> {
        let ends = Opened::owned(handles, layout, CHILD_ASKS, REPLY_NOTIFY, REQUEST_NOTIFY)?;
        Requester::over(ends, layout)
    }

    fn over(ends: Opened, layout: Layout) -> Result<Requester, OpenError> {
        let wake = ends.listener.try_notifier();
        let wake = Arc::new(wake.map_err(tutti_ipc_notify::OpenError::from)?);
        let opened = ends.region.atomic_u64(REQUESTER_OPENED)?;
        let mem = RegionMem::new(ends.region, layout)?;
        if opened
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(OpenError::Opened);
        }
        Ok(Requester {
            core: core::Requester::new(mem, ends.notifier, ends.listener, layout.shape()),
            wake,
            child: None,
            opened_in_child: true,
        })
    }

    /// Arranges for the child that `command` spawns to receive the exchange, and returns the
    /// [`Share`] to finish after the spawn: [`Share::handles`] gives the [`Handles`] to send the
    /// child for [`Responder::open`].
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system refuses, or [`ShareError::NotShareable`] for a requester made
    /// by [`channel`], whose responder is in this process, or opened by a child.
    pub fn share_with(&self, command: &mut Command) -> Result<Share, ShareError> {
        let Some(child) = &self.child else {
            return Err(ShareError::NotShareable);
        };
        child.share_with(self.core.mem().region(), command)
    }

    /// Returns the handles of the exchange, owned, for a child that is already running: send them
    /// to it, in this order, and it builds its end with [`Responder::open_owned`] and a
    /// [`Layout`] of the same three numbers as this one's.
    ///
    /// The first is the region. Windows has two more, the events of the two notification channels;
    /// Linux and macOS have none. They go by `SCM_RIGHTS` on Unix, and on Windows by
    /// `DuplicateHandle` into the child's process. They are duplicates: drop them once sent.
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system cannot duplicate a handle, or [`ShareError::NotShareable`]
    /// for a requester made by [`channel`] or opened by a child.
    pub fn try_clone_to_owned(&self) -> Result<Vec<OwnedHandle>, ShareError> {
        let Some(child) = &self.child else {
            return Err(ShareError::NotShareable);
        };
        child.try_clone_to_owned(self.core.mem().region())
    }

    /// Returns a handle with which another thread ends this requester's waits: see
    /// [`DisconnectHandle`].
    #[must_use]
    pub fn disconnect_handle(&self) -> DisconnectHandle {
        DisconnectHandle {
            core: self.core.disconnect_handle(self.wake.clone()),
        }
    }

    /// Starts a new epoch, for a replacement of the responder: call it before the replacement
    /// opens the exchange.
    ///
    /// Requests in flight are forgotten and sequence numbers start again from 1; the
    /// [counts](Requester::counts) are kept. A [disconnect](DisconnectHandle) of the old responder
    /// no longer applies, and its handles do nothing from here on. The old responder, if it is still running, finds its
    /// [`recv`](Responder::recv_deadline) end with
    /// [`Disconnected`](std::sync::mpsc::RecvTimeoutError::Disconnected) and its
    /// [`reply`](Responder::reply) refused as [`Superseded`](ReplyError::Superseded); a reply it
    /// wrote before it noticed carries the old epoch and is ignored (and counted as
    /// [`stale`](RequesterCounts::stale)), even if its number is one the new epoch has reused.
    ///
    /// A reply is written under a claim of its slot, which only the claimant ends by publishing,
    /// so an old responder and a new one never write the same slot at once, however the old one
    /// is scheduled (even stopped for a long time inside a reply and resumed after the restart):
    /// the second to claim is refused ([`ReplyError::Busy`]). A restart leaves every claim alone.
    /// The price is that a responder that dies inside a reply write leaves its slot claimed, and
    /// replies to numbers that map to it are refused `Busy` until
    /// [`restart_reclaiming`](Requester::restart_reclaiming).
    ///
    /// A requester a child [opened](Requester::open) does nothing here: its responder is the
    /// parent's, which has no replacement on the same exchange.
    pub fn restart(&mut self) {
        if !self.opened_in_child {
            self.core.restart();
        }
    }

    /// As [`restart`](Requester::restart), and frees the reply slots the old responder left
    /// claimed: for a responder that died inside a reply write.
    ///
    /// Call it only when the old responder can write no more, that is when its process has been
    /// waited on. A claim is what keeps two writers out of one slot: freeing one whose owner is
    /// only stopped lets the owner's late stores land under the new epoch's stamp.
    pub fn restart_reclaiming(&mut self) {
        if !self.opened_in_child {
            self.core.restart_reclaiming();
        }
    }

    /// Publishes `request` (at most [`Layout::request_len`] bytes) and notifies the responder. Never
    /// waits. If the ring is full the oldest slot is reused: the reply to the request that was in
    /// it reads as [`Skipped`](RecvReplyTimeoutError::Skipped).
    ///
    /// # Errors
    ///
    /// [`SendError::TooLong`] for a longer request; [`SendError::Disconnected`] once the responder
    /// was dropped or [disconnected](DisconnectHandle).
    pub fn send(&mut self, request: &[u8]) -> Result<Seq, SendError> {
        self.core.send(request)
    }

    /// Takes the reply to `seq` if it is there, copying it into `buf` (the first bytes, if `buf` is
    /// shorter) and returning the number of bytes copied. Never waits.
    ///
    /// # Errors
    ///
    /// [`TryRecvReplyError::Empty`] if it is not there yet, [`TryRecvReplyError::Skipped`] if it will not
    /// come, [`TryRecvReplyError::Disconnected`] if the responder was dropped or
    /// [disconnected](DisconnectHandle).
    pub fn try_recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, TryRecvReplyError> {
        self.core.try_recv(seq, buf).map_err(|miss| match miss {
            Miss::NotYet => TryRecvReplyError::Empty,
            Miss::Skipped => TryRecvReplyError::Skipped,
            Miss::Disconnected => TryRecvReplyError::Disconnected,
        })
    }

    /// Waits for the reply to `seq` for at most `timeout`; see [`Requester`] for what it answers.
    ///
    /// # Errors
    ///
    /// [`RecvReplyTimeoutError`].
    pub fn recv_timeout(
        &mut self,
        seq: Seq,
        timeout: Duration,
        buf: &mut [u8],
    ) -> Result<usize, RecvReplyTimeoutError> {
        self.recv_deadline(seq, deadline_in(timeout), buf)
    }

    /// Waits for the reply to `seq` with no deadline, as
    /// [`Receiver::recv`](std::sync::mpsc::Receiver::recv) does; see [`Requester`] for what ends the
    /// wait.
    ///
    /// # Errors
    ///
    /// [`RecvReplyError`].
    pub fn recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, RecvReplyError> {
        loop {
            match self.core.recv_deadline(seq, None, buf) {
                Ok(n) => return Ok(n),
                Err(Miss::NotYet) => {}
                Err(Miss::Skipped) => return Err(RecvReplyError::Skipped),
                Err(Miss::Disconnected) => return Err(RecvReplyError::Disconnected),
            }
        }
    }

    /// Waits for the reply to `seq` until `deadline`; see [`Requester`] for what it answers. A
    /// deadline already past never waits.
    ///
    /// # Errors
    ///
    /// [`RecvReplyTimeoutError`].
    pub fn recv_deadline(
        &mut self,
        seq: Seq,
        deadline: Instant,
        buf: &mut [u8],
    ) -> Result<usize, RecvReplyTimeoutError> {
        self.core
            .recv_deadline(seq, Some(deadline), buf)
            .map_err(|miss| match miss {
                Miss::NotYet => RecvReplyTimeoutError::Timeout,
                Miss::Skipped => RecvReplyTimeoutError::Skipped,
                Miss::Disconnected => RecvReplyTimeoutError::Disconnected,
            })
    }

    /// Returns what this requester has lost and discarded.
    #[must_use]
    pub fn counts(&self) -> RequesterCounts {
        self.core.counts()
    }
}

/// The answering end: takes requests and replies to them.
///
/// Either process may have it. A child that answers opens it with [`open`](Responder::open) from a
/// parent that asks ([`Requester::create`]). A parent that answers makes it with
/// [`create`](Responder::create) and the child asks ([`Requester::open`]).
///
/// A responder takes the newest request that has arrived and passes over older ones (counted in
/// [`Received::skipped`] and [`counts`](Responder::counts)): an answer to a request the
/// requester has stopped waiting for is wasted work. Its errors are std's: a receive that finds
/// nothing is [`Empty`](std::sync::mpsc::TryRecvError::Empty) or
/// [`Timeout`](std::sync::mpsc::RecvTimeoutError::Timeout), and one whose requester was dropped
/// or [disconnected](DisconnectHandle) (or, after a [`restart`](Requester::restart), whose epoch
/// ended) is `Disconnected`.
///
/// A killed requester sets no flag: by itself its responder waits on. The thread that sees its
/// process exit, or any thread that wants this end to stop, ends the waits with a
/// [`DisconnectHandle`].
///
/// None of the methods that receive or reply allocates or takes a lock.
#[derive(Debug)]
pub struct Responder {
    core: core::Responder<RegionMem, Notifier, Listener>,
    /// Notifies `core`'s own request listener.
    wake: Arc<Notifier>,
    /// The ends a child's requester opens; `None` for an exchange made by [`channel`] and for a
    /// responder a child opened.
    child: Option<ChildEnds>,
}

impl Responder {
    /// Makes an exchange this process answers on and a child process will ask on: a region and two
    /// notification channels. Share it with [`share_with`](Responder::share_with) before spawning
    /// the child. (For a parent that asks, see [`Requester::create`].)
    ///
    /// # Errors
    ///
    /// [`CreateError`] when the system refuses the shared memory or a notification channel.
    pub fn create(layout: Layout) -> Result<Responder, CreateError> {
        let ends = Created::new(layout, CHILD_ASKS)?;
        let wake = ends.request_listener.try_notifier();
        Ok(Responder {
            wake: Arc::new(wake.map_err(tutti_ipc_notify::CreateError::from)?),
            core: core::Responder::new(
                RegionMem::new(ends.region, layout)?,
                ends.request_listener,
                ends.reply_notifier,
                layout.shape(),
            ),
            child: Some(ChildEnds {
                listener: ends.reply_listener,
                notifier: ends.request_notifier,
            }),
        })
    }

    /// Opens, in a child, the exchange its parent made with [`Requester::create`], from the
    /// [`Handles`] the parent's [`Requester::share_with`] returned. `layout` must equal the
    /// parent's. A responder opened after a [`Requester::restart`] belongs to the new epoch.
    ///
    /// # Errors
    ///
    /// [`OpenError`] when the handles are not an exchange of this layout that the child answers on.
    pub fn open(handles: Handles, layout: Layout) -> Result<Responder, OpenError> {
        let ends = Opened::inherited(handles, layout, PARENT_ASKS, REQUEST_NOTIFY, REPLY_NOTIFY)?;
        Responder::over(ends, layout)
    }

    /// Arranges for the child that `command` spawns to receive the exchange, and returns the
    /// [`Share`] to finish after the spawn: [`Share::handles`] gives the [`Handles`] to send the
    /// child for [`Requester::open`].
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system refuses, or [`ShareError::NotShareable`] for a responder made
    /// by [`channel`], whose requester is in this process, or opened by a child.
    pub fn share_with(&self, command: &mut Command) -> Result<Share, ShareError> {
        let Some(child) = &self.child else {
            return Err(ShareError::NotShareable);
        };
        child.share_with(self.core.mem().region(), command)
    }

    /// Returns the handles of the exchange, owned, for a child that is already running, which
    /// builds its end with [`Requester::open_owned`]; as [`Requester::try_clone_to_owned`] does for
    /// the other direction.
    ///
    /// # Errors
    ///
    /// [`ShareError`] when the system cannot duplicate a handle, or [`ShareError::NotShareable`]
    /// for a responder made by [`channel`] or opened by a child.
    pub fn try_clone_to_owned(&self) -> Result<Vec<OwnedHandle>, ShareError> {
        let Some(child) = &self.child else {
            return Err(ShareError::NotShareable);
        };
        child.try_clone_to_owned(self.core.mem().region())
    }

    /// Returns a handle with which another thread ends this responder's waits: see
    /// [`DisconnectHandle`].
    #[must_use]
    pub fn disconnect_handle(&self) -> DisconnectHandle {
        DisconnectHandle {
            core: self.core.disconnect_handle(self.wake.clone()),
        }
    }

    /// Takes the newest request if one has arrived, copying it into `buf` (the first bytes, if
    /// `buf` is shorter). Never waits.
    ///
    /// # Errors
    ///
    /// [`TryRecvError::Empty`](std::sync::mpsc::TryRecvError::Empty) if there is none,
    /// `Disconnected` if the requester was dropped or a restart superseded this responder.
    pub fn try_recv(&mut self, buf: &mut [u8]) -> Result<Received, std::sync::mpsc::TryRecvError> {
        self.core.try_recv(buf).map_err(|idle| match idle {
            Idle::NotYet => std::sync::mpsc::TryRecvError::Empty,
            Idle::Disconnected => std::sync::mpsc::TryRecvError::Disconnected,
        })
    }

    /// Waits for a request with no deadline, as
    /// [`Receiver::recv`](std::sync::mpsc::Receiver::recv) does; see [`Responder`] for what ends the
    /// wait.
    ///
    /// # Errors
    ///
    /// [`RecvError`](std::sync::mpsc::RecvError) once the requester is gone.
    pub fn recv(&mut self, buf: &mut [u8]) -> Result<Received, std::sync::mpsc::RecvError> {
        loop {
            match self.core.recv_deadline(None, buf) {
                Ok(received) => return Ok(received),
                Err(Idle::NotYet) => {}
                Err(Idle::Disconnected) => return Err(std::sync::mpsc::RecvError),
            }
        }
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
    ) -> Result<Received, std::sync::mpsc::RecvTimeoutError> {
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
    ) -> Result<Received, std::sync::mpsc::RecvTimeoutError> {
        self.core
            .recv_deadline(Some(deadline), buf)
            .map_err(|idle| match idle {
                Idle::NotYet => std::sync::mpsc::RecvTimeoutError::Timeout,
                Idle::Disconnected => std::sync::mpsc::RecvTimeoutError::Disconnected,
            })
    }

    /// Opens the exchange a parent made, from the owned handles its
    /// [`Requester::try_clone_to_owned`] returned, received in a message, and a `layout` equal to
    /// the parent's. The checks are those of [`open`](Responder::open).
    ///
    /// The handles are the responder's from here on: they are closed when it is dropped, or at once
    /// if the exchange is refused, so a long-lived process that opens one exchange after another
    /// keeps nothing of the old ones. On Unix the descriptor is close-on-exec afterwards.
    ///
    /// # Errors
    ///
    /// [`OpenError::Handles`] for a list of another length than an exchange's, otherwise as
    /// [`open`](Responder::open).
    pub fn open_owned(handles: Vec<OwnedHandle>, layout: Layout) -> Result<Responder, OpenError> {
        let ends = Opened::owned(handles, layout, PARENT_ASKS, REQUEST_NOTIFY, REPLY_NOTIFY)?;
        Responder::over(ends, layout)
    }

    fn over(ends: Opened, layout: Layout) -> Result<Responder, OpenError> {
        let wake = ends.listener.try_notifier();
        Ok(Responder {
            wake: Arc::new(wake.map_err(tutti_ipc_notify::OpenError::from)?),
            core: core::Responder::new(
                RegionMem::new(ends.region, layout)?,
                ends.listener,
                ends.notifier,
                layout.shape(),
            ),
            child: None,
        })
    }

    /// Answers request `seq` with `reply` (at most [`Layout::reply_len`] bytes) and notifies the
    /// requester. Never waits.
    ///
    /// Answer in the order taken. A reply to a request older than one already answered takes that
    /// one's slot when their numbers differ by a multiple of `depth`, and the newer reply, if not
    /// yet read, is then [`Skipped`](RecvReplyTimeoutError::Skipped).
    ///
    /// A request taken and never answered leaves a [`recv`](Requester::recv) on it waiting for as
    /// long as this end lives: a responder that fails to make an answer (a panic it catches, a
    /// reply refused as too long) replies with an error of the caller's own, or is dropped.
    ///
    /// # Errors
    ///
    /// [`ReplyError::TooLong`], [`ReplyError::Superseded`] after a restart,
    /// [`ReplyError::Disconnected`] once the requester was dropped or
    /// [disconnected](DisconnectHandle).
    pub fn reply(&mut self, seq: Seq, reply: &[u8]) -> Result<(), ReplyError> {
        self.core.reply(seq, reply)
    }

    /// Returns what this responder has passed over and discarded.
    #[must_use]
    pub fn counts(&self) -> ResponderCounts {
        self.core.counts()
    }
}
