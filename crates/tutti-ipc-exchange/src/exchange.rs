use std::fmt;
use std::process::{Child, Command};
use std::str::FromStr;
use std::time::{Duration, Instant};

use tutti_ipc_notify::{self as notify, Listener, Notifier};
use tutti_ipc_shm::{Handle, OwnedHandle, Region, RegionHandle, Share as RegionShare};

use crate::core::{self, Idle, Miss};
use crate::error::{
    CreateError, OpenError, ParseHandlesError, RecvReplyError, RecvReplyTimeoutError, ReplyError,
    SendError, ShareError, TryRecvReplyError,
};
use crate::events;
use crate::layout::{
    CHILD_ASKS, Layout, PARENT_ASKS, REPLY_NOTIFY, REQUEST_NOTIFY, REQUESTER_OPENED,
};
use crate::region_mem::RegionMem;
use crate::sync::{Arc, Ordering};
use crate::types::{Received, RequesterCounts, ResponderCounts, Seq};

/// The handle numbers a child needs to open the exchange its parent made.
///
/// It is written as `region:listener:notifier`, with `-` for a missing one, and [`str::parse`]
/// reads it back. So it can be sent as a line of text. On Linux and macOS only the first number
/// exists; Windows has two more, for the events that wake each side.
///
/// The numbers come from [`Share::handles`] and are for [`Responder::open`] or [`Requester::open`].
/// Opening takes them: each is then this process's to close, and opens nothing a second time.
///
/// # Examples
///
/// ```
/// use tutti_ipc_exchange::Handles;
///
/// // As it looks on Linux.
/// let handles: Handles = "5:-:-".parse()?;
/// assert_eq!(handles.to_string(), "5:-:-");
/// assert!("5".parse::<Handles>().is_err());
/// # Ok::<(), tutti_ipc_exchange::ParseHandlesError>(())
/// ```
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

/// What the other process needs to build its end of an exchange.
///
/// [`Requester::create`] and [`Responder::create`] return it beside this process's end. It has the
/// handle of the shared memory and, on Windows, the events that wake the other end.
///
/// A child that you start gets them through [`share_with`](PeerHandles::share_with). A child that
/// already runs is sent the handles themselves, `Vec::<OwnedHandle>::from(peer)`, or duplicates
/// from [`try_clone_to_owned`](PeerHandles::try_clone_to_owned).
///
/// Once it is dropped or converted, this process keeps none of the other end's handles. Keep it
/// only if you will give the exchange away again, to a new responder after a
/// [`restart`](Requester::restart).
///
/// # Examples
///
/// See [`Requester::create`] for the other end built from it.
#[derive(Debug)]
pub struct PeerHandles {
    region: RegionHandle,
    listener: Option<OwnedHandle>,
    notifier: Option<OwnedHandle>,
}

impl PeerHandles {
    /// Takes what the other process needs out of the creator's ends of the other end's channels,
    /// which close here.
    fn new(
        region: RegionHandle,
        listener: Listener,
        notifier: Notifier,
    ) -> Result<PeerHandles, CreateError> {
        let failed = |error| CreateError::from(tutti_ipc_notify::CreateError::from(error));
        Ok(PeerHandles {
            region,
            listener: listener.try_clone_to_owned().map_err(failed)?,
            notifier: notifier.try_clone_to_owned().map_err(failed)?,
        })
    }

    /// Prepares `command` so that the child it starts receives the exchange.
    ///
    /// Returns a [`Share`]. After the child is started, [`Share::handles`] gives the [`Handles`] to
    /// send it. The `Share` has duplicates of its own, so `self` may be dropped before the child is
    /// started.
    ///
    /// See the [crate examples](crate#two-processes) for the whole sequence.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError`] if the system refuses.
    pub fn share_with(&self, command: &mut Command) -> Result<Share, ShareError> {
        let event = |event: &Option<OwnedHandle>| match event {
            Some(event) => events::share(event).map_err(tutti_ipc_notify::ShareError::from),
            None => Ok(None),
        };
        Ok(Share {
            region: self.region.share_with(command)?,
            listener: event(&self.listener)?,
            notifier: event(&self.notifier)?,
        })
    }

    /// Returns duplicates of the handles, to send to a child that already runs.
    ///
    /// The child builds its end with [`Responder::open_owned`] or [`Requester::open_owned`], and a
    /// [`Layout`] of the same three numbers. The first handle is the shared memory. Windows has two
    /// more, the events; Linux and macOS have none. Drop them once they are sent.
    ///
    /// See [`Requester::create`] for an example.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError`] if the system cannot duplicate a handle.
    ///
    /// # Platform-specific behavior
    ///
    /// The handles go by `SCM_RIGHTS` on Unix, and on Windows by `DuplicateHandle` into the child's
    /// process.
    pub fn try_clone_to_owned(&self) -> Result<Vec<OwnedHandle>, ShareError> {
        let region = self.region.try_clone_to_owned();
        let mut handles = vec![region.map_err(tutti_ipc_shm::ShareError::from)?];
        for event in [&self.listener, &self.notifier].into_iter().flatten() {
            let copy = event.try_clone();
            handles.push(copy.map_err(tutti_ipc_notify::ShareError::from)?);
        }
        Ok(handles)
    }
}

/// The handles themselves, in the order of
/// [`try_clone_to_owned`](PeerHandles::try_clone_to_owned); nothing is duplicated.
impl From<PeerHandles> for Vec<OwnedHandle> {
    fn from(peer: PeerHandles) -> Vec<OwnedHandle> {
        std::iter::once(OwnedHandle::from(peer.region))
            .chain(peer.listener)
            .chain(peer.notifier)
            .collect()
    }
}

/// An exchange on its way to a child process.
///
/// [`PeerHandles::share_with`] makes it before the child is started, and
/// [`handles`](Share::handles) finishes it afterwards. See [`tutti_ipc_shm::Share`] for what each
/// system does with it.
#[must_use = "a Share has no effect until `handles` is called after the spawn"]
#[derive(Debug)]
pub struct Share {
    region: RegionShare,
    listener: Option<RegionShare>,
    notifier: Option<RegionShare>,
}

impl Share {
    /// Gives the started `child` the exchange, and returns the [`Handles`] to send it.
    ///
    /// Send them as a line on its standard input, say. The child passes them to [`Responder::open`]
    /// or [`Requester::open`]. Nothing of the `Share` is left in this process.
    ///
    /// See the [crate examples](crate#two-processes) for the whole sequence.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError`] if the system refuses to give the child a handle (Windows).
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

/// The exchange as its creator makes it: the region and both notification channels.
struct Created {
    region: Region,
    memory: RegionHandle,
    request_notifier: Notifier,
    request_listener: Listener,
    reply_notifier: Notifier,
    reply_listener: Listener,
}

impl Created {
    fn new(layout: Layout, magic: [u8; 8]) -> Result<Created, CreateError> {
        let (region, memory) = Region::create(layout.region_len(), &layout.format(magic))?;
        let (request_notifier, request_listener) =
            notify::channel(region.atomic_u32(REQUEST_NOTIFY)?)?;
        let (reply_notifier, reply_listener) = notify::channel(region.atomic_u32(REPLY_NOTIFY)?)?;
        Ok(Created {
            region,
            memory,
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
        let event = |handle| events::take(handle).map_err(tutti_ipc_notify::OpenError::from);
        let listener =
            Listener::open_owned(region.atomic_u32(waits_on)?, event(handles.listener)?)?;
        let notifier =
            Notifier::open_owned(region.atomic_u32(notifies)?, event(handles.notifier)?)?;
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

/// Ends the waits of one end of an exchange, from another thread.
///
/// An end cannot see that the other process has died. A thread that does see it, because it waits
/// for the child to exit, calls [`disconnect`](DisconnectHandle::disconnect). A thread that wants
/// the end to stop for any other reason does the same.
///
/// From then on every wait of that end, the present one too, ends with `Disconnected`, as if the
/// other end had been dropped:
///
/// * a requester's [`send`](Requester::send) returns [`SendError::Disconnected`], but a reply
///   already made is still delivered;
/// * a responder takes no further request, not even one already sent, and its
///   [`reply`](Responder::reply) returns [`ReplyError::Disconnected`].
///
/// The other process sees no change. A handle can be cloned and sent to other threads, and may
/// outlive the end it came from.
///
/// # Examples
///
/// A responder's blocking wait ends when another thread stops it:
///
/// ```
/// use tutti_ipc_exchange::{Layout, channel};
///
/// let (_requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;
/// let stop = responder.disconnect_handle();
/// let thread = std::thread::spawn(move || {
///     let mut buf = [0; 16];
///     responder.recv(&mut buf).is_err()
/// });
/// stop.disconnect();
/// assert!(thread.join().unwrap());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # After a restart
///
/// A requester's handle belongs to the responder it had when the handle was taken. After
/// [`restart`](Requester::restart) or [`restart_reclaiming`](Requester::restart_reclaiming), the
/// requester waits again, and an old handle does nothing, however late it is used. Take a new one
/// for the new responder.
#[derive(Clone, Debug)]
pub struct DisconnectHandle {
    core: core::Disconnect<Arc<Notifier>>,
}

impl DisconnectHandle {
    /// Ends this end's waits, and wakes it.
    ///
    /// It never allocates, waits or takes a lock. See [`DisconnectHandle`] for an example.
    pub fn disconnect(&self) {
        self.core.disconnect();
    }
}

/// Creates an exchange with both ends in this process, as [`std::sync::mpsc::channel`] creates a
/// channel.
///
/// The ends can be moved to other threads. For two processes use [`Requester::create`] and, in the
/// child, [`Responder::open`].
///
/// # Errors
///
/// Returns [`CreateError`] if the system refuses the shared memory or the means of waking the other
/// side.
///
/// # Examples
///
/// ```
/// use tutti_ipc_exchange::{Layout, TryRecvReplyError, channel};
///
/// let (mut requester, _responder) = channel(Layout::new(16, 16, 8)?)?;
/// let seq = requester.send(b"ping")?;
/// // Nobody has answered yet.
/// assert_eq!(requester.try_recv(seq, &mut [0; 16]), Err(TryRecvReplyError::Empty));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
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
            opened_in_child: false,
        },
        Responder {
            core: responder,
            wake: Arc::new(responder_wake.map_err(tutti_ipc_notify::CreateError::from)?),
        },
    ))
}

/// The asking end: sends requests and collects their replies.
///
/// Either process may have it. A parent that asks makes it with [`create`](Requester::create), and
/// the child answers with [`Responder::open`]. A child that asks calls [`open`](Requester::open),
/// and its parent answers with [`Responder::create`].
///
/// # Examples
///
/// [`send`](Requester::send) returns the request's [`Seq`], and you ask for the reply by it.
/// Several requests can be out at once, and their replies need not be collected in order:
///
/// ```
/// use tutti_ipc_exchange::{Layout, TryRecvReplyError, channel};
///
/// let (mut requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
/// let mut buf = [0; 8];
///
/// let first = requester.send(b"1")?;
/// let request = responder.try_recv(&mut buf)?;
/// responder.reply(request.seq, b"one")?;
/// let second = requester.send(b"2")?;
///
/// assert_eq!(requester.try_recv(second, &mut buf), Err(TryRecvReplyError::Empty));
/// assert_eq!(requester.try_recv(first, &mut buf), Ok(3));
/// assert_eq!(&buf[..3], b"one");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// The responder takes only the newest request. One it passed over answers `Skipped` at once:
///
/// ```
/// use tutti_ipc_exchange::{Layout, TryRecvReplyError, channel};
///
/// let (mut requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
/// let mut buf = [0; 8];
///
/// let old = requester.send(b"old")?;
/// let new = requester.send(b"new")?;
/// let request = responder.try_recv(&mut buf)?;
/// assert_eq!((request.seq, request.skipped), (new, 1));
/// responder.reply(request.seq, b"done")?;
///
/// assert_eq!(requester.try_recv(old, &mut buf), Err(TryRecvReplyError::Skipped));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # What a `recv` returns
///
/// The `recv` methods check these in order:
///
/// 1. The reply is there: it is copied into your buffer, checked after the copy, and the number of
///    bytes is returned.
/// 2. It will never come, because the responder has answered a later request or the reply was
///    overwritten: [`Skipped`](RecvReplyTimeoutError::Skipped), at once.
/// 3. The responder was dropped or [disconnected](DisconnectHandle):
///    [`Disconnected`](RecvReplyTimeoutError::Disconnected).
/// 4. Otherwise they wait until the deadline and return
///    [`Timeout`](RecvReplyTimeoutError::Timeout).
///
/// A request that timed out is remembered. If its reply comes later, it is counted in
/// [`counts`](Requester::counts)`.late` and goes to no other request.
///
/// # Choosing a deadline
///
/// A deadline that is already past takes whatever is there. It never waits or calls into the
/// system, and neither does [`try_recv`](Requester::try_recv). An audio thread can use either of
/// two patterns. It can send a block and wait for its reply with a deadline a little before the
/// next block is due. Or it can send block `n` and collect the reply to block `n - k` without
/// waiting.
///
/// # If the responder is killed
///
/// A killed process sets no flag. Each timed wait then ends with `Timeout`, and
/// [`recv`](Requester::recv) never returns. Finding out is up to you. A parent can ask the `Child`
/// it started. A child can read from the pipe or `tutti-ipc-channel` channel from its parent, which
/// closes when the parent exits. The thread that finds out ends the waits with a
/// [`DisconnectHandle`]. A program that calls `recv` needs such a thread.
///
/// None of the methods that send or receive allocates or takes a lock.
#[derive(Debug)]
pub struct Requester {
    core: core::Requester<RegionMem, Notifier, Listener>,
    /// Notifies `core`'s own reply listener.
    wake: Arc<Notifier>,
    /// The exchange's creator, and so its responder, is the parent process.
    opened_in_child: bool,
}

impl Requester {
    /// Creates an exchange that this process asks on and a child process answers on.
    ///
    /// Returns this process's end and the [`PeerHandles`] the child's end is built from. For a
    /// child that asks, use [`Responder::create`].
    ///
    /// # Errors
    ///
    /// Returns [`CreateError`] if the system refuses the shared memory or the means of waking the
    /// other side.
    ///
    /// # Examples
    ///
    /// The responder is built here from duplicates of the handles, as a child that was sent them
    /// would:
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, Requester, Responder};
    ///
    /// let layout = Layout::new(16, 16, 8)?;
    /// let (mut requester, peer) = Requester::create(layout)?;
    /// let mut responder = Responder::open_owned(peer.try_clone_to_owned()?, layout)?;
    ///
    /// requester.send(b"hi")?;
    /// let mut buf = [0; 16];
    /// assert_eq!(responder.try_recv(&mut buf)?.len, 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn create(layout: Layout) -> Result<(Requester, PeerHandles), CreateError> {
        let ends = Created::new(layout, PARENT_ASKS)?;
        let wake = ends.reply_listener.try_notifier();
        let peer = PeerHandles::new(ends.memory, ends.request_listener, ends.reply_notifier)?;
        let requester = Requester {
            wake: Arc::new(wake.map_err(tutti_ipc_notify::CreateError::from)?),
            core: core::Requester::new(
                RegionMem::new(ends.region, layout)?,
                ends.request_notifier,
                ends.reply_listener,
                layout.shape(),
            ),
            opened_in_child: false,
        };
        Ok((requester, peer))
    }

    /// Opens, in a child, the exchange its parent made with [`Responder::create`].
    ///
    /// `handles` is what [`Share::handles`] gave the parent. `layout` must equal the parent's.
    ///
    /// An exchange has one requester in its life. A child that replaces one that opened it needs an
    /// exchange of its own.
    ///
    /// # Errors
    ///
    /// * [`OpenError::Opened`] if a requester opened this exchange before.
    /// * Another [`OpenError`] if the handles are not an exchange of this layout that the child
    ///   asks on.
    ///
    /// # Examples
    ///
    /// The child reads the line its parent wrote:
    ///
    /// ```no_run
    /// use tutti_ipc_exchange::{Handles, Layout, Requester};
    ///
    /// let mut line = String::new();
    /// std::io::stdin().read_line(&mut line)?;
    /// let layout = Layout::new(16, 4096, 2)?; // the parent's three numbers
    /// let requester = Requester::open(line.trim().parse::<Handles>()?, layout)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open(handles: Handles, layout: Layout) -> Result<Requester, OpenError> {
        let ends = Opened::inherited(handles, layout, CHILD_ASKS, REPLY_NOTIFY, REQUEST_NOTIFY)?;
        Requester::over(ends, layout)
    }

    /// Opens the exchange from handles this process owns, in a child that was already running.
    ///
    /// The handles are the parent's [`PeerHandles`], received in a message. They are the
    /// requester's from here on. Otherwise this is [`open`](Requester::open).
    ///
    /// # Errors
    ///
    /// * [`OpenError::Handles`] if the list has the wrong length.
    /// * Otherwise as [`open`](Requester::open).
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, Requester, Responder};
    ///
    /// let layout = Layout::new(16, 16, 8)?;
    /// let (mut responder, peer) = Responder::create(layout)?;
    /// let mut requester = Requester::open_owned(peer.try_clone_to_owned()?, layout)?;
    ///
    /// requester.send(b"hi")?;
    /// assert_eq!(responder.try_recv(&mut [0; 16])?.len, 2);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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
            opened_in_child: true,
        })
    }

    /// Sets how long a wait for a reply spins before it sleeps.
    ///
    /// To spin is to check over and over without sleeping. The default is zero. Use it when the
    /// reply is expected within microseconds. [`Listener::set_spin`] says what it costs and when it
    /// is dangerous.
    ///
    /// It applies to every `recv` method that waits. A [`try_recv`](Requester::try_recv) or a
    /// deadline already past never spins, and no wait spins past its deadline. It changes nothing
    /// for the responder.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tutti_ipc_exchange::{Layout, channel};
    ///
    /// let (mut requester, _responder) = channel(Layout::new(16, 16, 8)?)?;
    /// requester.set_spin(Duration::from_micros(20));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn set_spin(&mut self, dur: Duration) {
        self.core.reply_listen_mut().set_spin(dur);
    }

    /// Returns a handle with which another thread ends this requester's waits.
    ///
    /// See [`DisconnectHandle`] for an example.
    #[must_use]
    pub fn disconnect_handle(&self) -> DisconnectHandle {
        DisconnectHandle {
            core: self.core.disconnect_handle(self.wake.clone()),
        }
    }

    /// Starts over for a new responder, after the old one died or must be replaced.
    ///
    /// Call it before the new responder opens the exchange. It opens it from the [`PeerHandles`],
    /// as the first one did.
    ///
    /// # What it does
    ///
    /// * Requests in flight are forgotten: asking for one by its [`Seq`] returns `Skipped`.
    /// * Numbers start again from 1, and the [counts](Requester::counts) are kept.
    /// * A [disconnect](DisconnectHandle) of the old responder no longer applies.
    /// * A requester that a child [opened](Requester::open) does nothing here. Its responder is the
    ///   parent, which is never replaced on the same exchange.
    ///
    /// # The old responder
    ///
    /// If it still runs, its [`recv`](Responder::recv_deadline) ends with
    /// [`Disconnected`](std::sync::mpsc::RecvTimeoutError::Disconnected) and its
    /// [`reply`](Responder::reply) is refused as [`Superseded`](ReplyError::Superseded). A reply it
    /// wrote before it noticed is ignored and counted as [`stale`](RequesterCounts::stale), even if
    /// the new responder has been asked a request with that number.
    ///
    /// # A slot left claimed
    ///
    /// A responder claims a reply slot while it writes it. An old and a new responder therefore
    /// never write the same slot at once, even if the old one was stopped for a long time in the
    /// middle of a reply: the second is refused with [`ReplyError::Busy`]. A restart leaves every
    /// claim alone. So a responder that died while writing leaves its slot claimed. Replies to
    /// numbers that map to that slot are refused until
    /// [`restart_reclaiming`](Requester::restart_reclaiming).
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, Requester, Responder, TryRecvReplyError};
    ///
    /// let layout = Layout::new(16, 16, 8)?;
    /// let (mut requester, peer) = Requester::create(layout)?;
    /// let old = requester.send(b"lost")?;
    ///
    /// requester.restart();
    /// let _responder = Responder::open_owned(peer.try_clone_to_owned()?, layout)?;
    /// assert_eq!(requester.try_recv(old, &mut [0; 16]), Err(TryRecvReplyError::Skipped));
    /// assert_eq!(requester.send(b"again")?.get(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn restart(&mut self) {
        if !self.opened_in_child {
            self.core.restart();
        }
    }

    /// As [`restart`](Requester::restart), and also frees the reply slots the old responder left
    /// claimed.
    ///
    /// It is for a responder that died while writing a reply. Call it only when the old responder
    /// can write no more, that is, when you have waited for its process to exit. A claim is what
    /// keeps two writers out of one slot. If you free the claim of a process that is only stopped,
    /// what it writes later lands in the new responder's reply.
    ///
    /// See [`restart`](Requester::restart) for an example.
    pub fn restart_reclaiming(&mut self) {
        if !self.opened_in_child {
            self.core.restart_reclaiming();
        }
    }

    /// Sends `request` to the responder, without waiting, and returns its number.
    ///
    /// If all the slots are in use, the oldest is reused. The reply to the request that was in it
    /// then reads as [`Skipped`](RecvReplyTimeoutError::Skipped) once the responder has answered a
    /// newer one.
    ///
    /// # Errors
    ///
    /// * [`SendError::TooLong`] if `request` is longer than the layout's
    ///   [request length](Layout::request_len).
    /// * [`SendError::Disconnected`] if the responder was dropped or
    ///   [disconnected](DisconnectHandle).
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, SendError, channel};
    ///
    /// let (mut requester, responder) = channel(Layout::new(4, 4, 8)?)?;
    /// assert_eq!(requester.send(b"1")?.get(), 1);
    /// assert_eq!(requester.send(b"hello"), Err(SendError::TooLong { len: 5, max: 4 }));
    ///
    /// drop(responder);
    /// assert_eq!(requester.send(b"2"), Err(SendError::Disconnected));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn send(&mut self, request: &[u8]) -> Result<Seq, SendError> {
        self.core.send(request)
    }

    /// Takes the reply to `seq` if it is there, without waiting.
    ///
    /// The reply is copied into `buf`, and the number of bytes copied is returned. If `buf` is
    /// shorter than the reply, you get its first bytes.
    ///
    /// See [`Requester`] for examples.
    ///
    /// # Errors
    ///
    /// * [`TryRecvReplyError::Empty`] if the reply is not there yet.
    /// * [`TryRecvReplyError::Skipped`] if it will never come.
    /// * [`TryRecvReplyError::Disconnected`] if the responder was dropped or
    ///   [disconnected](DisconnectHandle).
    pub fn try_recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, TryRecvReplyError> {
        self.core.try_recv(seq, buf).map_err(|miss| match miss {
            Miss::NotYet => TryRecvReplyError::Empty,
            Miss::Skipped => TryRecvReplyError::Skipped,
            Miss::Disconnected => TryRecvReplyError::Disconnected,
        })
    }

    /// Waits for the reply to `seq` for at most `timeout`.
    ///
    /// It returns what [`Requester`] lists under "What a `recv` returns". A `timeout` too long to
    /// add to the clock waits for a year.
    ///
    /// # Errors
    ///
    /// Returns a [`RecvReplyTimeoutError`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tutti_ipc_exchange::{Layout, RecvReplyTimeoutError, channel};
    ///
    /// let (mut requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
    /// let seq = requester.send(b"ping")?;
    /// let mut buf = [0; 8];
    /// let late = requester.recv_timeout(seq, Duration::from_millis(1), &mut buf);
    /// assert_eq!(late, Err(RecvReplyTimeoutError::Timeout));
    ///
    /// let request = responder.try_recv(&mut buf)?;
    /// responder.reply(request.seq, b"pong")?;
    /// assert_eq!(requester.recv_timeout(seq, Duration::from_millis(1), &mut buf), Ok(4));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn recv_timeout(
        &mut self,
        seq: Seq,
        timeout: Duration,
        buf: &mut [u8],
    ) -> Result<usize, RecvReplyTimeoutError> {
        self.recv_deadline(seq, deadline_in(timeout), buf)
    }

    /// Waits for the reply to `seq`, with no deadline.
    ///
    /// It is the counterpart of [`Receiver::recv`](std::sync::mpsc::Receiver::recv). If the
    /// responder can be killed, see [`Requester`] for how to end the wait. Do not call it from an
    /// audio thread.
    ///
    /// # Errors
    ///
    /// * [`RecvReplyError::Skipped`] if the reply will never come.
    /// * [`RecvReplyError::Disconnected`] if the responder was dropped or
    ///   [disconnected](DisconnectHandle).
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, RecvReplyError, channel};
    ///
    /// let (mut requester, responder) = channel(Layout::new(8, 8, 8)?)?;
    /// let seq = requester.send(b"ping")?;
    /// drop(responder);
    /// assert_eq!(requester.recv(seq, &mut [0; 8]), Err(RecvReplyError::Disconnected));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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

    /// Waits for the reply to `seq` until `deadline`.
    ///
    /// A deadline already past never waits. It returns what [`Requester`] lists under "What a
    /// `recv` returns".
    ///
    /// # Errors
    ///
    /// Returns a [`RecvReplyTimeoutError`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Instant;
    /// use tutti_ipc_exchange::{Layout, RecvReplyTimeoutError, channel};
    ///
    /// let (mut requester, _responder) = channel(Layout::new(8, 8, 8)?)?;
    /// let seq = requester.send(b"ping")?;
    /// let now = requester.recv_deadline(seq, Instant::now(), &mut [0; 8]);
    /// assert_eq!(now, Err(RecvReplyTimeoutError::Timeout));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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

    /// Returns what this requester has lost or thrown away.
    #[must_use]
    pub fn counts(&self) -> RequesterCounts {
        self.core.counts()
    }
}

/// The answering end: takes requests and replies to them.
///
/// Either process may have it. A child that answers calls [`open`](Responder::open), and its parent
/// asks with [`Requester::create`]. A parent that answers makes it with
/// [`create`](Responder::create), and the child asks with [`Requester::open`].
///
/// A responder takes the newest request that has arrived and passes over older ones: an answer to a
/// request nobody waits for any more is wasted work. It counts them in [`Received::skipped`] and
/// [`counts`](Responder::counts).
///
/// # Examples
///
/// A responder's loop. It ends when the requester is dropped:
///
/// ```
/// use tutti_ipc_exchange::{Layout, channel};
///
/// let (requester, mut responder) = channel(Layout::new(16, 16, 8)?)?;
/// let server = std::thread::spawn(move || {
///     let mut buf = [0; 16];
///     while let Ok(request) = responder.recv(&mut buf) {
///         // An error here means the requester left or restarted.
///         let _ = responder.reply(request.seq, &buf[..request.len]);
///     }
/// });
/// drop(requester);
/// server.join().unwrap();
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Errors
///
/// The receive methods return the errors of [`std::sync::mpsc`]. `Disconnected` means that the
/// requester was dropped or [disconnected](DisconnectHandle), or that the requester has
/// [restarted](Requester::restart) and this responder is the old one.
///
/// A killed requester sets no flag, so its responder waits on. A thread that sees the process exit,
/// or any thread that wants this end to stop, uses a [`DisconnectHandle`].
///
/// None of the methods that receive or reply allocates or takes a lock.
#[derive(Debug)]
pub struct Responder {
    core: core::Responder<RegionMem, Notifier, Listener>,
    /// Notifies `core`'s own request listener.
    wake: Arc<Notifier>,
}

impl Responder {
    /// Creates an exchange that this process answers on and a child process asks on.
    ///
    /// Returns this process's end and the [`PeerHandles`] the child's end is built from. For a
    /// parent that asks, use [`Requester::create`].
    ///
    /// # Errors
    ///
    /// Returns [`CreateError`] if the system refuses the shared memory or the means of waking the
    /// other side.
    ///
    /// See [`Requester::open_owned`] for an example.
    pub fn create(layout: Layout) -> Result<(Responder, PeerHandles), CreateError> {
        let ends = Created::new(layout, CHILD_ASKS)?;
        let wake = ends.request_listener.try_notifier();
        let peer = PeerHandles::new(ends.memory, ends.reply_listener, ends.request_notifier)?;
        let responder = Responder {
            wake: Arc::new(wake.map_err(tutti_ipc_notify::CreateError::from)?),
            core: core::Responder::new(
                RegionMem::new(ends.region, layout)?,
                ends.request_listener,
                ends.reply_notifier,
                layout.shape(),
            ),
        };
        Ok((responder, peer))
    }

    /// Opens, in a child, the exchange its parent made with [`Requester::create`].
    ///
    /// `handles` is what [`Share::handles`] gave the parent. `layout` must equal the parent's. A
    /// responder that opens after a [`Requester::restart`] belongs to the new start.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError`] if the handles are not an exchange of this layout that the child
    /// answers on.
    ///
    /// # Examples
    ///
    /// The child reads the line its parent wrote, and answers until the parent is done:
    ///
    /// ```no_run
    /// use tutti_ipc_exchange::{Handles, Layout, Responder};
    ///
    /// let mut line = String::new();
    /// std::io::stdin().read_line(&mut line)?;
    /// let layout = Layout::new(4096, 4096, 2)?; // the parent's three numbers
    /// let mut responder = Responder::open(line.trim().parse::<Handles>()?, layout)?;
    ///
    /// let mut block = [0; 4096];
    /// while let Ok(request) = responder.recv(&mut block) {
    ///     let _ = responder.reply(request.seq, &block[..request.len]);
    /// }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open(handles: Handles, layout: Layout) -> Result<Responder, OpenError> {
        let ends = Opened::inherited(handles, layout, PARENT_ASKS, REQUEST_NOTIFY, REPLY_NOTIFY)?;
        Responder::over(ends, layout)
    }

    /// Returns a handle with which another thread ends this responder's waits.
    ///
    /// See [`DisconnectHandle`] for an example.
    #[must_use]
    pub fn disconnect_handle(&self) -> DisconnectHandle {
        DisconnectHandle {
            core: self.core.disconnect_handle(self.wake.clone()),
        }
    }

    /// Takes the newest request if one has arrived, without waiting.
    ///
    /// The request is copied into `buf`. If `buf` is shorter than the request, you get its first
    /// bytes.
    ///
    /// # Errors
    ///
    /// * [`TryRecvError::Empty`](std::sync::mpsc::TryRecvError::Empty) if there is none.
    /// * `Disconnected` if the requester was dropped or [disconnected](DisconnectHandle), or
    ///   restarted the exchange.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::mpsc::TryRecvError;
    /// use tutti_ipc_exchange::{Layout, channel};
    ///
    /// let (mut requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
    /// let mut buf = [0; 2];
    /// assert_eq!(responder.try_recv(&mut buf), Err(TryRecvError::Empty));
    ///
    /// requester.send(b"note")?;
    /// assert_eq!(responder.try_recv(&mut buf)?.len, 2);
    /// assert_eq!(&buf, b"no"); // the buffer was too short for all of it
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn try_recv(&mut self, buf: &mut [u8]) -> Result<Received, std::sync::mpsc::TryRecvError> {
        self.core.try_recv(buf).map_err(|idle| match idle {
            Idle::NotYet => std::sync::mpsc::TryRecvError::Empty,
            Idle::Disconnected => std::sync::mpsc::TryRecvError::Disconnected,
        })
    }

    /// Waits for a request, with no deadline.
    ///
    /// It is the counterpart of [`Receiver::recv`](std::sync::mpsc::Receiver::recv). See
    /// [`Responder`] for what ends the wait and for an example.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError`](std::sync::mpsc::RecvError) if the requester was dropped or
    /// [disconnected](DisconnectHandle), or restarted the exchange.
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
    /// A `timeout` too long to add to the clock waits for a year.
    ///
    /// # Errors
    ///
    /// * [`RecvTimeoutError::Timeout`](std::sync::mpsc::RecvTimeoutError::Timeout) if none came in
    ///   time.
    /// * `Disconnected`, as [`try_recv`](Responder::try_recv).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::mpsc::RecvTimeoutError;
    /// use std::time::Duration;
    /// use tutti_ipc_exchange::{Layout, channel};
    ///
    /// let (_requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
    /// let result = responder.recv_timeout(Duration::from_millis(1), &mut [0; 8]);
    /// assert_eq!(result, Err(RecvTimeoutError::Timeout));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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
    /// As [`recv_timeout`](Responder::recv_timeout).
    ///
    /// See [`recv_timeout`](Responder::recv_timeout) for an example.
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

    /// Opens the exchange from handles this process owns, in a child that was already running.
    ///
    /// The handles are the parent's [`PeerHandles`], received in a message. `layout` must equal the
    /// parent's. The checks are those of [`open`](Responder::open).
    ///
    /// The handles are the responder's from here on. The one of the shared memory is closed before
    /// this returns. Windows' two events are closed when the responder is dropped, or at once if
    /// the exchange is refused. So a process that opens one exchange after another keeps nothing of
    /// the old ones.
    ///
    /// See [`Requester::create`] for an example.
    ///
    /// # Errors
    ///
    /// * [`OpenError::Handles`] if the list has the wrong length.
    /// * Otherwise as [`open`](Responder::open).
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
        })
    }

    /// Answers request `seq` with `reply`, without waiting, and wakes the requester.
    ///
    /// Answer requests in the order you took them. A reply to a request older than one already
    /// answered takes the newer one's slot when their numbers differ by a multiple of the depth.
    /// The newer reply, if not yet read, then reads as [`Skipped`](RecvReplyTimeoutError::Skipped).
    ///
    /// A request you take and never answer leaves a [`recv`](Requester::recv) on it waiting for as
    /// long as this end lives. So a responder that fails to make an answer should reply with an
    /// error of your own, or be dropped. A failure may be a panic it catches, or a reply refused as
    /// too long.
    ///
    /// # Errors
    ///
    /// * [`ReplyError::TooLong`] if `reply` is longer than the layout's
    ///   [reply length](Layout::reply_len).
    /// * [`ReplyError::Superseded`] after a restart.
    /// * [`ReplyError::Disconnected`] if the requester was dropped or
    ///   [disconnected](DisconnectHandle).
    /// * [`ReplyError::AlreadyReplied`] if `seq` has its reply already.
    /// * [`ReplyError::Busy`] if an old responder is still writing in the slot.
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, ReplyError, channel};
    ///
    /// let (mut requester, mut responder) = channel(Layout::new(8, 8, 8)?)?;
    /// requester.send(b"ping")?;
    /// let request = responder.try_recv(&mut [0; 8])?;
    /// responder.reply(request.seq, b"pong")?;
    /// assert_eq!(responder.reply(request.seq, b"pong"), Err(ReplyError::AlreadyReplied));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn reply(&mut self, seq: Seq, reply: &[u8]) -> Result<(), ReplyError> {
        self.core.reply(seq, reply)
    }

    /// Returns what this responder has passed over or thrown away.
    #[must_use]
    pub fn counts(&self) -> ResponderCounts {
        self.core.counts()
    }
}
