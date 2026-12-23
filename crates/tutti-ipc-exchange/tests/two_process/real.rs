use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc::{RecvError, RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use tutti_ipc_exchange::{
    Handles, Layout, OpenError, PeerHandles, RecvReplyError, RecvReplyTimeoutError, ReplyError,
    Requester, Responder, SendError, Share,
};

/// A wait that must end because of an event gets this long: a hang guard, never a measure.
const GUARD: Duration = Duration::from_secs(60);

/// Which process of an exchange's two asks. The parent makes the exchange either way.
#[derive(Clone, Copy, Debug)]
enum Asker {
    Parent,
    Child,
}

const BOTH: [Asker; 2] = [Asker::Parent, Asker::Child];

impl Asker {
    /// The child's part in the exchange, as its argument.
    fn child_part(self) -> &'static str {
        match self {
            Asker::Parent => "answers",
            Asker::Child => "asks",
        }
    }
}

fn layout() -> Layout {
    Layout::new(64, 64, 8).unwrap()
}

/// Longer than a page, not a whole number of words, and another length each way.
fn large() -> Layout {
    Layout::new(64 * 1024 + 3, 64 * 1024 + 5, 2).unwrap()
}

fn guard(seconds: u64) {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(seconds));
        eprintln!("hang guard: no test or child takes {seconds} s");
        std::process::exit(2);
    });
}

/// The reply to a request: every byte plus one.
fn answer(request: &[u8]) -> Vec<u8> {
    request.iter().map(|b| b.wrapping_add(1)).collect()
}

/// A child that is killed when the guard drops, so a failed test leaves nothing running.
struct Kill {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Kill {
    fn line_to_child(&mut self) {
        self.link().say("go");
    }

    fn line_from_child(&mut self) -> String {
        self.link().hear()
    }

    fn link(&mut self) -> Link<'_> {
        Link {
            input: &mut self.stdout,
            output: &mut self.stdin,
        }
    }

    fn succeeds(mut self) {
        assert!(self.child.wait().unwrap().success(), "the child failed");
    }
}

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Lines between the two processes of an exchange, apart from it.
struct Link<'a> {
    input: &'a mut dyn BufRead,
    output: &'a mut dyn Write,
}

impl Link<'_> {
    fn say(&mut self, text: &str) {
        writeln!(self.output, "{text}").unwrap();
        self.output.flush().unwrap();
    }

    fn hear(&mut self) -> String {
        let mut line = String::new();
        assert_ne!(self.input.read_line(&mut line).unwrap(), 0, "the peer left");
        line.trim().to_owned()
    }
}

/// Spawns this binary as `child <args>`, with the exchange `share` gives it: the handles are the
/// first line the child reads from its standard input.
fn spawn(args: &[&str], share: impl FnOnce(&mut Command) -> Share) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.arg("child").args(args);
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let share = share(&mut command);
    let mut child = command.spawn().unwrap();
    let handles = share.handles(&child).unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{handles}").unwrap();
    stdin.flush().unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    Kill {
        child,
        stdin,
        stdout,
    }
}

/// A child that answers on the exchange `peer` is for.
fn spawn_answering(peer: &PeerHandles, args: &[&str]) -> Kill {
    spawn(args, |command| peer.share_with(command).unwrap())
}

/// A child that asks on it.
fn spawn_asking(peer: &PeerHandles, args: &[&str]) -> Kill {
    spawn(args, |command| peer.share_with(command).unwrap())
}

fn read_handles() -> Handles {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    line.trim().parse().unwrap()
}

fn say(text: &str) {
    println!("{text}");
    std::io::stdout().flush().unwrap();
}

fn hold() {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
}

// ---- the cases that run in both directions: a script for each end ----

struct Case {
    name: &'static str,
    layout: fn() -> Layout,
    asks: fn(Requester, Link<'_>),
    answers: fn(Responder, Link<'_>),
}

/// Answers every request until the requester goes away, waiting with no deadline.
fn echo(mut responder: Responder, _: Link<'_>) {
    let mut buf = [0; 64];
    while let Ok(request) = responder.recv(&mut buf) {
        match responder.reply(request.seq, &answer(&buf[..request.len])) {
            // The requester may leave with requests still outstanding.
            Ok(()) | Err(ReplyError::Disconnected) => {}
            Err(other) => panic!("{other:?}"),
        }
    }
}

fn round_trips(mut requester: Requester, _: Link<'_>) {
    let mut reply = [0; 64];
    for i in 0u32..10_000 {
        let request = [i as u8, (i >> 8) as u8, 3];
        let seq = requester.send(&request).unwrap();
        let n = if i % 2 == 0 {
            requester.recv(seq, &mut reply).unwrap()
        } else {
            requester.recv_timeout(seq, GUARD, &mut reply).unwrap()
        };
        assert_eq!(&reply[..n], answer(&request).as_slice(), "round {i}");
    }
    // Pipelined: send block k, then collect block k - 3.
    let mut pending = std::collections::VecDeque::new();
    for i in 0u32..2_000 {
        let request = [i as u8, 9];
        pending.push_back((requester.send(&request).unwrap(), request));
        if pending.len() > 3 {
            let (seq, request) = pending.pop_front().unwrap();
            match requester.recv(seq, &mut reply) {
                Ok(n) => assert_eq!(&reply[..n], answer(&request).as_slice()),
                Err(RecvReplyError::Skipped) => {}
                Err(other) => panic!("{other:?}"),
            }
        }
    }
    assert_eq!(requester.counts().torn, 0);
}

const LARGE_ROUNDS: usize = 500;

/// A request of the longest length, different in every round and along its length.
fn large_request(round: usize) -> Vec<u8> {
    (0..large().request_len())
        .map(|at| (at * 31 + at / 251 + round) as u8)
        .collect()
}

/// A reply of the longest length: the request's bytes, each plus one, around again.
fn large_reply(request: &[u8]) -> Vec<u8> {
    let bytes = request.iter().cycle().take(large().reply_len());
    bytes.map(|b| b.wrapping_add(1)).collect()
}

fn asks_full_size(mut requester: Requester, _: Link<'_>) {
    let mut reply = vec![0; large().reply_len()];
    for round in 0..LARGE_ROUNDS {
        let request = large_request(round);
        let seq = requester.send(&request).unwrap();
        let n = requester.recv(seq, &mut reply).unwrap();
        assert_eq!(n, large().reply_len(), "round {round}");
        assert!(reply == large_reply(&request), "round {round}");
    }
}

fn answers_full_size(mut responder: Responder, _: Link<'_>) {
    let mut request = vec![0; large().request_len()];
    let mut rounds = 0;
    while let Ok(received) = responder.recv(&mut request) {
        assert_eq!(received.len, large().request_len());
        assert!(request == large_request(rounds), "round {rounds}");
        responder
            .reply(received.seq, &large_reply(&request))
            .unwrap();
        rounds += 1;
    }
    assert_eq!(rounds, LARGE_ROUNDS);
}

fn asks_a_responder_that_leaves(mut requester: Requester, mut link: Link<'_>) {
    let seq = requester.send(&[1]).unwrap();
    let mut buf = [0; 64];
    assert_eq!(
        requester.recv(seq, &mut buf),
        Err(RecvReplyError::Disconnected)
    );
    assert_eq!(requester.send(&[2]), Err(SendError::Disconnected));
    link.say("saw it");
}

fn takes_a_request_and_drops(mut responder: Responder, mut link: Link<'_>) {
    responder.recv(&mut [0; 64]).unwrap();
    drop(responder);
    // The process lives on: it is the drop that the requester sees.
    assert_eq!(link.hear(), "saw it");
}

fn takes_a_request_and_panics(mut responder: Responder, mut link: Link<'_>) {
    let thread = std::thread::spawn(move || {
        responder.recv(&mut [0; 64]).unwrap();
        panic!("a panic in the middle of an answer, as the test means");
    });
    assert!(thread.join().is_err());
    assert_eq!(link.hear(), "saw it");
}

fn drops_while_the_responder_waits(requester: Requester, mut link: Link<'_>) {
    assert_eq!(link.hear(), "waiting");
    drop(requester);
    assert_eq!(link.hear(), "saw it");
}

fn waits_for_a_requester_that_leaves(mut responder: Responder, mut link: Link<'_>) {
    link.say("waiting");
    assert_eq!(responder.recv(&mut [0; 64]), Err(RecvError));
    link.say("saw it");
}

fn asks_slowly(mut requester: Requester, mut link: Link<'_>) {
    let mut buf = [0; 64];
    let slow = requester.send(b"slow").unwrap();
    assert_eq!(link.hear(), "took");
    // The deadline is "now": the responder holds the reply, so this one gives up.
    assert_eq!(
        requester.recv_deadline(slow, Instant::now(), &mut buf),
        Err(RecvReplyTimeoutError::Timeout)
    );
    link.say("go"); // it replies now, after the deadline
    let next = requester.send(b"next").unwrap();
    let n = requester.recv_timeout(next, GUARD, &mut buf).unwrap();
    assert_eq!(
        &buf[..n],
        b"ofyu",
        "the reply to the request asked for, not the late one"
    );
    assert_eq!(requester.counts().late, 1);
}

/// Holds the reply to "slow" until told, then sends it.
fn answers_late(mut responder: Responder, mut link: Link<'_>) {
    let mut buf = [0; 64];
    while let Ok(request) = responder.recv(&mut buf) {
        if &buf[..request.len] == b"slow" {
            link.say("took");
            link.hear();
        }
        match responder.reply(request.seq, &answer(&buf[..request.len])) {
            Ok(()) | Err(ReplyError::Disconnected) => {}
            Err(other) => panic!("{other:?}"),
        }
    }
}

fn asks_three_at_once(mut requester: Requester, mut link: Link<'_>) {
    assert_eq!(link.hear(), "ready");
    let first = requester.send(&[1]).unwrap();
    let second = requester.send(&[2]).unwrap();
    let third = requester.send(&[3]).unwrap();
    link.say("go");
    let mut buf = [0; 64];
    assert_eq!(requester.recv_timeout(third, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 4);
    // Answered as "moved on", with or without a deadline, because the reply to a later request
    // is in.
    assert_eq!(
        requester.recv_timeout(first, GUARD, &mut buf),
        Err(RecvReplyTimeoutError::Skipped)
    );
    assert_eq!(
        requester.recv(second, &mut buf),
        Err(RecvReplyError::Skipped)
    );
}

/// Waits to be told, then takes the newest of the requests that piled up.
fn takes_the_newest(mut responder: Responder, mut link: Link<'_>) {
    link.say("ready");
    link.hear();
    let mut buf = [0; 64];
    let request = responder.recv(&mut buf).unwrap();
    assert_eq!((request.skipped, responder.counts().skipped), (2, 2));
    responder
        .reply(request.seq, &answer(&buf[..request.len]))
        .unwrap();
    assert_eq!(responder.recv(&mut buf), Err(RecvError), "nothing more");
}

const CASES: &[Case] = &[
    Case {
        name: "round_trips_lockstep_and_pipelined",
        layout,
        asks: round_trips,
        answers: echo,
    },
    Case {
        name: "full_size_payloads_arrive_whole",
        layout: large,
        asks: asks_full_size,
        answers: answers_full_size,
    },
    Case {
        name: "a_dropped_responder_ends_a_wait_with_no_deadline",
        layout,
        asks: asks_a_responder_that_leaves,
        answers: takes_a_request_and_drops,
    },
    Case {
        name: "a_responder_that_panics_leaves_the_requester_an_error",
        layout,
        asks: asks_a_responder_that_leaves,
        answers: takes_a_request_and_panics,
    },
    Case {
        name: "a_dropped_requester_ends_a_wait_with_no_deadline",
        layout,
        asks: drops_while_the_responder_waits,
        answers: waits_for_a_requester_that_leaves,
    },
    Case {
        name: "a_late_reply_is_discarded_and_counted",
        layout,
        asks: asks_slowly,
        answers: answers_late,
    },
    Case {
        name: "a_reply_past_the_asked_one_is_answered_at_once",
        layout,
        asks: asks_three_at_once,
        answers: takes_the_newest,
    },
];

fn run_case(case: &Case, asker: Asker) {
    let layout = (case.layout)();
    let args = [case.name, asker.child_part()];
    match asker {
        Asker::Parent => {
            let (requester, peer) = Requester::create(layout).unwrap();
            let mut child = spawn_answering(&peer, &args);
            drop(peer);
            (case.asks)(requester, child.link());
            child.succeeds();
        }
        Asker::Child => {
            let (responder, peer) = Responder::create(layout).unwrap();
            let mut child = spawn_asking(&peer, &args);
            drop(peer);
            (case.answers)(responder, child.link());
            child.succeeds();
        }
    }
}

fn case_child(case: &Case, part: &str) {
    let handles = read_handles();
    let layout = (case.layout)();
    let mut input = BufReader::new(std::io::stdin());
    let mut output = std::io::stdout();
    let link = Link {
        input: &mut input,
        output: &mut output,
    };
    match part {
        "answers" => (case.answers)(Responder::open(handles, layout).unwrap(), link),
        "asks" => (case.asks)(Requester::open(handles, layout).unwrap(), link),
        other => panic!("unknown part {other}"),
    }
}

// ---- a peer process that is killed ----

/// The child that waits, with no deadline, for its parent: as requester for the reply to the
/// request it sends, as responder for the request after the one it answers. A thread of it sees
/// the parent go, by the end of its standard input, and ends the wait.
fn waiter(part: &str) {
    let handles = read_handles();
    let watch = |handle: tutti_ipc_exchange::DisconnectHandle| {
        std::thread::spawn(move || {
            // Nothing more is written: this returns when the parent's end of the pipe closes.
            let _ = std::io::stdin().read_line(&mut String::new());
            handle.disconnect();
        });
    };
    let mut buf = [0; 64];
    match part {
        "asks" => {
            let mut requester = Requester::open(handles, layout()).unwrap();
            watch(requester.disconnect_handle());
            let seq = requester.send(&[1]).unwrap();
            assert_eq!(
                requester.recv(seq, &mut buf),
                Err(RecvReplyError::Disconnected)
            );
        }
        "answers" => {
            let mut responder = Responder::open(handles, layout()).unwrap();
            watch(responder.disconnect_handle());
            let request = responder.recv(&mut buf).unwrap();
            responder.reply(request.seq, &[2]).unwrap();
            assert_eq!(responder.recv(&mut buf), Err(RecvError));
        }
        other => panic!("unknown part {other}"),
    }
    say("ended");
}

/// The parent that is killed: it makes an exchange, spawns a [`waiter`] on it, which shares its
/// standard output, and once the waiter is at its wait says so and lives on until killed.
fn doomed(part: &str) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", "waiter", part]);
    command.stdin(Stdio::piped());
    let spawned = |share: Share, mut command: Command| {
        let mut child = command.spawn().unwrap();
        let handles = share.handles(&child).unwrap();
        writeln!(child.stdin.as_mut().unwrap(), "{handles}").unwrap();
        child
    };
    let mut buf = [0; 64];
    // The ends and the child, with the pipe to its standard input, live until this is killed.
    // Reached only if nothing killed this process: then the child is ended here.
    let linger = |mut child: Child| {
        say("waiting");
        std::thread::sleep(GUARD);
        let _ = child.kill();
        let _ = child.wait();
    };
    match part {
        "asks" => {
            let (mut responder, peer) = Responder::create(layout()).unwrap();
            let share = peer.share_with(&mut command).unwrap();
            drop(peer);
            let child = spawned(share, command);
            responder.recv(&mut buf).unwrap();
            linger(child);
        }
        "answers" => {
            let (mut requester, peer) = Requester::create(layout()).unwrap();
            let share = peer.share_with(&mut command).unwrap();
            drop(peer);
            let child = spawned(share, command);
            let seq = requester.send(&[1]).unwrap();
            requester.recv(seq, &mut buf).unwrap();
            linger(child);
        }
        other => panic!("unknown part {other}"),
    }
}

fn a_killed_parent_leaves_the_childs_wait_to_end(asker: Asker) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", "doomed", asker.child_part()]);
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut parent = Kill {
        stdin: child.stdin.take().unwrap(),
        stdout: BufReader::new(child.stdout.take().unwrap()),
        child,
    };
    assert_eq!(parent.line_from_child(), "waiting");
    parent.child.kill().unwrap();
    parent.child.wait().unwrap();
    // The grandchild writes to the same pipe. Without the end of its wait it says nothing until
    // its hang guard ends it.
    assert_eq!(parent.line_from_child(), "ended");
}

/// Takes one request and never answers it.
fn hangs(part: &str) {
    let handles = read_handles();
    match part {
        "answers" => {
            let mut responder = Responder::open(handles, layout()).unwrap();
            responder.recv(&mut [0; 64]).unwrap();
            say("took");
            hold();
        }
        "asks" => {
            let mut requester = Requester::open(handles, layout()).unwrap();
            let seq = requester.send(&[1]).unwrap();
            let _ = requester.recv(seq, &mut [0; 64]);
        }
        other => panic!("unknown part {other}"),
    }
}

/// A killed child sets no flag: a wait with a deadline runs out, and one without ends when the
/// thread that saw the exit disconnects.
fn a_disconnect_ends_the_wait_on_a_killed_child(asker: Asker) {
    let kill_then_disconnect = |mut child: Kill, handle: tutti_ipc_exchange::DisconnectHandle| {
        std::thread::spawn(move || {
            child.child.kill().unwrap();
            child.child.wait().unwrap();
            handle.disconnect();
        })
    };
    let short = Duration::from_millis(50);
    let args = ["hang", asker.child_part()];
    let mut buf = [0; 64];
    match asker {
        Asker::Parent => {
            let (mut requester, peer) = Requester::create(layout()).unwrap();
            let mut child = spawn_answering(&peer, &args);
            drop(peer);
            let seq = requester.send(&[1]).unwrap();
            assert_eq!(child.line_from_child(), "took");
            let watcher = kill_then_disconnect(child, requester.disconnect_handle());
            assert_eq!(
                requester.recv(seq, &mut buf),
                Err(RecvReplyError::Disconnected)
            );
            assert_eq!(requester.send(&[2]), Err(SendError::Disconnected));
            watcher.join().unwrap();
        }
        Asker::Child => {
            let (mut responder, peer) = Responder::create(layout()).unwrap();
            let child = spawn_asking(&peer, &args);
            drop(peer);
            let request = responder.recv(&mut buf).unwrap();
            assert_eq!(
                responder.recv_timeout(short, &mut buf),
                Err(RecvTimeoutError::Timeout)
            );
            let watcher = kill_then_disconnect(child, responder.disconnect_handle());
            assert_eq!(responder.recv(&mut buf), Err(RecvError));
            assert_eq!(
                responder.reply(request.seq, &[2]),
                Err(ReplyError::Disconnected)
            );
            assert_eq!(responder.try_recv(&mut buf), Err(TryRecvError::Disconnected));
            watcher.join().unwrap();
        }
    }
}

// ---- sending owned handles to a running child ----

/// How owned handles reach a child that is already running: `SCM_RIGHTS` over a socket that is the
/// child's standard input, with the layout's three numbers as the message's bytes.
#[cfg(unix)]
mod transfer {
    use std::io::{IoSlice, IoSliceMut};
    use std::mem::MaybeUninit;
    use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
    use std::os::unix::net::UnixStream;
    use std::process::{Child, Command, Stdio};

    use rustix::io::{FdFlags, fcntl_getfd};
    use rustix::net::{
        RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
        SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
    };
    use tutti_ipc_exchange::{Layout, OpenError};
    use tutti_ipc_shm::OwnedHandle;

    pub(super) struct Sender(UnixStream);

    pub(super) fn spawn(command: &mut Command) -> (Child, Sender) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        command.stdin(Stdio::from(OwnedFd::from(theirs)));
        let child = command.spawn().unwrap();
        // The command keeps the child's end open until it is given another.
        command.stdin(Stdio::null());
        (child, Sender(ours))
    }

    impl Sender {
        pub(super) fn send(&mut self, _child: &Child, layout: Layout, handles: Vec<OwnedHandle>) {
            let mut bytes = [0; 24];
            for (at, n) in [layout.request_len(), layout.reply_len(), layout.depth()]
                .into_iter()
                .enumerate()
            {
                bytes[at * 8..][..8].copy_from_slice(&(n as u64).to_le_bytes());
            }
            let fds: Vec<BorrowedFd<'_>> = handles.iter().map(AsFd::as_fd).collect();
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
            let mut ancillary = SendAncillaryBuffer::new(&mut space);
            assert!(ancillary.push(SendAncillaryMessage::ScmRights(&fds)));
            let sent = sendmsg(
                &self.0,
                &[IoSlice::new(&bytes)],
                &mut ancillary,
                SendFlags::empty(),
            )
            .unwrap();
            assert_eq!(sent, bytes.len());
        }
    }

    /// The next message, or `None` when the parent closed its end.
    pub(super) fn receive() -> Option<(Layout, Vec<OwnedHandle>)> {
        let mut bytes = [0; 24];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
        let mut ancillary = RecvAncillaryBuffer::new(&mut space);
        // Without `MSG_CMSG_CLOEXEC` (macOS has none), so what arrives is not close-on-exec.
        let got = recvmsg(
            std::io::stdin().as_fd(),
            &mut [IoSliceMut::new(&mut bytes)],
            &mut ancillary,
            RecvFlags::empty(),
        )
        .unwrap();
        if got.bytes == 0 {
            return None;
        }
        assert_eq!(got.bytes, bytes.len());
        let mut handles = Vec::new();
        for message in ancillary.drain() {
            if let RecvAncillaryMessage::ScmRights(fds) = message {
                handles.extend(fds);
            }
        }
        let n = |at: usize| u64::from_le_bytes(bytes[at * 8..][..8].try_into().unwrap()) as usize;
        Some((Layout::new(n(0), n(1), n(2)).unwrap(), handles))
    }

    /// Opens an end and checks that it closed the descriptor it was given.
    pub(super) fn open<End>(
        layout: Layout,
        handles: Vec<OwnedHandle>,
        open_owned: fn(Vec<OwnedHandle>, Layout) -> Result<End, OpenError>,
    ) -> End {
        let raw: Vec<_> = handles.iter().map(AsRawFd::as_raw_fd).collect();
        for fd in &handles {
            assert!(!fcntl_getfd(fd).unwrap().contains(FdFlags::CLOEXEC));
        }
        let end = open_owned(handles, layout).unwrap();
        for raw in raw {
            // SAFETY: the borrow only reads the descriptor's flags; a closed number fails with
            // `EBADF`, and nothing in this process has opened one since.
            let fd = unsafe { BorrowedFd::borrow_raw(raw) };
            assert_eq!(fcntl_getfd(fd), Err(rustix::io::Errno::BADF));
        }
        end
    }

    /// The descriptors this process has open (`/dev/fd` is `/proc/self/fd` on Linux).
    pub(super) fn open_count() -> usize {
        std::fs::read_dir("/dev/fd").unwrap().count()
    }

    /// A descriptor count is exact.
    pub(super) const SLACK: usize = 0;
}

/// As the Unix one: `DuplicateHandle` into the child, and the numbers as a line on its standard
/// input.
#[cfg(windows)]
mod transfer {
    use std::io::{BufRead, Write};
    use std::os::windows::io::{AsRawHandle, FromRawHandle};
    use std::process::{Child, ChildStdin, Command, Stdio};

    use tutti_ipc_exchange::{Layout, OpenError};
    use tutti_ipc_shm::OwnedHandle;
    use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle, HANDLE};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};

    pub(super) struct Sender(ChildStdin);

    pub(super) fn spawn(command: &mut Command) -> (Child, Sender) {
        command.stdin(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        (child, Sender(stdin))
    }

    impl Sender {
        pub(super) fn send(&mut self, child: &Child, layout: Layout, handles: Vec<OwnedHandle>) {
            write!(
                self.0,
                "{} {} {}",
                layout.request_len(),
                layout.reply_len(),
                layout.depth()
            )
            .unwrap();
            for handle in handles {
                let mut copy: HANDLE = std::ptr::null_mut();
                // SAFETY: both process handles and the source are open; the copy is valid only in
                // the child, which takes ownership of it.
                let ok = unsafe {
                    DuplicateHandle(
                        GetCurrentProcess(),
                        handle.as_raw_handle().cast(),
                        child.as_raw_handle().cast(),
                        &mut copy,
                        0,
                        0,
                        DUPLICATE_SAME_ACCESS,
                    )
                };
                assert_ne!(ok, 0);
                write!(self.0, " {}", copy as usize).unwrap();
            }
            writeln!(self.0).unwrap();
            self.0.flush().unwrap();
        }
    }

    pub(super) fn receive() -> Option<(Layout, Vec<OwnedHandle>)> {
        let mut line = String::new();
        if std::io::stdin().lock().read_line(&mut line).unwrap() == 0 {
            return None;
        }
        let numbers: Vec<usize> = line.split_whitespace().map(|n| n.parse().unwrap()).collect();
        let handles = numbers[3..]
            .iter()
            // SAFETY: the parent duplicated this handle into this process for it to own.
            .map(|&raw| unsafe { OwnedHandle::from_raw_handle(raw as *mut _) })
            .collect();
        Some((
            Layout::new(numbers[0], numbers[1], numbers[2]).unwrap(),
            handles,
        ))
    }

    pub(super) fn open<End>(
        layout: Layout,
        handles: Vec<OwnedHandle>,
        open_owned: fn(Vec<OwnedHandle>, Layout) -> Result<End, OpenError>,
    ) -> End {
        open_owned(handles, layout).unwrap()
    }

    pub(super) fn open_count() -> usize {
        let mut count = 0;
        // SAFETY: the pseudo handle of this process and a writable count.
        let ok = unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut count) };
        assert_ne!(ok, 0);
        count as usize
    }

    /// The system opens and closes handles of its own; a leak here would be three a round.
    pub(super) const SLACK: usize = 50;
}

const EXCHANGES: usize = 100;

/// A child that lives on: opens each exchange it is sent, asks or answers one request on it and
/// drops it.
fn owned_child(part: &str) -> i32 {
    let mut buf = [0; 64];
    let mut after_first = None;
    let mut served = 0;
    while let Some((layout, handles)) = transfer::receive() {
        match part {
            "answers" => {
                let mut responder = transfer::open(layout, handles, Responder::open_owned);
                let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
                responder
                    .reply(request.seq, &answer(&buf[..request.len]))
                    .unwrap();
                // The requester leaves; so does this responder.
                assert_eq!(
                    responder.recv_timeout(GUARD, &mut buf),
                    Err(RecvTimeoutError::Disconnected)
                );
            }
            "asks" => {
                let mut requester = transfer::open(layout, handles, Requester::open_owned);
                let seq = requester.send(&[served as u8]).unwrap();
                assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
                assert_eq!(buf[0], served as u8 + 1);
            }
            other => panic!("unknown part {other}"),
        }
        served += 1;
        after_first.get_or_insert_with(transfer::open_count);
    }
    let after_last = transfer::open_count();
    let after_first = after_first.unwrap();
    if served != EXCHANGES || after_last > after_first + transfer::SLACK {
        eprintln!("{served} served, {after_first} open after the first, {after_last} at the end");
        return 1;
    }
    0
}

// ---- the children ----

fn child(args: &[String]) -> i32 {
    guard(120);
    let role = args[2].as_str();
    let part = args.get(3).map_or("", String::as_str);
    if let Some(case) = CASES.iter().find(|case| case.name == role) {
        case_child(case, part);
        return 0;
    }
    match role {
        "owned" => return owned_child(part),
        "waiter" => {
            waiter(part);
            return 0;
        }
        "doomed" => {
            doomed(part);
            return 0;
        }
        "hang" => {
            hangs(part);
            return 0;
        }
        _ => {}
    }
    let handles = read_handles();
    match role {
        "wrong-layout" | "wrong-side" => {
            let layout = match role {
                "wrong-layout" => Layout::new(64, 64, 16).unwrap(),
                _ => layout(),
            };
            // The child's part is the one it was given, or for "wrong-side" the other one.
            let asks = (part == "asks") != (role == "wrong-side");
            let refused = if asks {
                Requester::open(handles, layout).map(drop)
            } else {
                Responder::open(handles, layout).map(drop)
            };
            let right = match refused {
                Err(OpenError::Region(tutti_ipc_shm::OpenError::Layout { .. })) => {
                    role == "wrong-layout"
                }
                Err(OpenError::Region(tutti_ipc_shm::OpenError::BadMagic)) => role == "wrong-side",
                _ => false,
            };
            return i32::from(!right);
        }
        // Answers every request until the requester goes away.
        "echo" => {
            let responder = Responder::open(handles, layout()).unwrap();
            say("ready");
            let mut input = BufReader::new(std::io::stdin());
            let mut output = std::io::stdout();
            let link = Link {
                input: &mut input,
                output: &mut output,
            };
            echo(responder, link);
        }
        // Takes one request, then answers it after being superseded: refused.
        "zombie" => {
            let mut responder = Responder::open(handles, layout()).unwrap();
            let request = responder.recv_timeout(GUARD, &mut [0; 64]).unwrap();
            say("took");
            hold();
            return i32::from(
                responder.reply(request.seq, b"old") != Err(ReplyError::Superseded),
            );
        }
        other => panic!("unknown child {other}"),
    }
    0
}

// ---- the tests ----

/// The wait ends at its deadline on a killed child, which says nothing.
fn a_killed_child_never_hangs_a_wait_with_a_deadline(asker: Asker) {
    let args = ["hang", asker.child_part()];
    let short = Duration::from_millis(50);
    let mut buf = [0; 64];
    match asker {
        Asker::Parent => {
            let (mut requester, peer) = Requester::create(layout()).unwrap();
            let mut child = spawn_answering(&peer, &args);
            drop(peer);
            let seq = requester.send(&[1]).unwrap();
            assert_eq!(child.line_from_child(), "took");
            child.child.kill().unwrap();
            child.child.wait().unwrap();
            assert_eq!(
                requester.recv_timeout(seq, short, &mut buf),
                Err(RecvReplyTimeoutError::Timeout)
            );
            // Sending never waits, and a ring that goes round only overwrites.
            for i in 0..20u8 {
                let seq = requester.send(&[i]).unwrap();
                assert_eq!(
                    requester.recv_deadline(seq, Instant::now(), &mut buf),
                    Err(RecvReplyTimeoutError::Timeout)
                );
            }
            assert_eq!(requester.counts().late, 0);
        }
        Asker::Child => {
            let (mut responder, peer) = Responder::create(layout()).unwrap();
            let mut child = spawn_asking(&peer, &args);
            drop(peer);
            responder.recv_timeout(GUARD, &mut buf).unwrap();
            child.child.kill().unwrap();
            child.child.wait().unwrap();
            assert_eq!(
                responder.recv_timeout(short, &mut buf),
                Err(RecvTimeoutError::Timeout)
            );
        }
    }
}

/// The parent's restart and the requester's replacement of a disconnected responder: only a child
/// that answers is replaced on the same exchange.
fn a_restart_supersedes_the_old_child_and_a_new_one_answers() {
    let (mut requester, peer) = Requester::create(layout()).unwrap();
    let mut old = spawn_answering(&peer, &["zombie"]);
    let first = requester.send(b"first").unwrap();
    assert_eq!(old.line_from_child(), "took");

    requester.restart();
    let mut new = spawn_answering(&peer, &["echo"]);
    assert_eq!(new.line_from_child(), "ready");
    let again = requester.send(b"again").unwrap();
    assert_eq!(again.get(), first.get(), "the numbers start again");
    let mut buf = [0; 64];
    let n = requester.recv_timeout(again, GUARD, &mut buf).unwrap();
    assert_eq!(&buf[..n], b"bhbjo", "answered by the new child");

    old.line_to_child(); // the old child answers now: refused as superseded
    old.succeeds();
    // Its refused reply left nothing behind.
    let next = requester.send(b"x").unwrap();
    assert_eq!(requester.recv_timeout(next, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], b'y');
    assert_eq!(requester.counts().stale, 0);
    drop(requester);
    new.succeeds();
}

fn exchanges_sent_to_a_running_child_leave_nothing_open(asker: Asker) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", "owned", asker.child_part()]);
    let (child, mut sender) = transfer::spawn(&mut command);
    struct Reap(Child);
    impl Drop for Reap {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut child = Reap(child);
    let layout = Layout::new(64, 64, 2).unwrap();
    let mut after_first = None;
    let mut buf = [0; 64];
    for i in 0..EXCHANGES {
        match asker {
            Asker::Parent => {
                let (mut requester, peer) = Requester::create(layout).unwrap();
                sender.send(&child.0, layout, peer.into());
                let seq = requester.send(&[i as u8]).unwrap();
                assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
                assert_eq!(buf[0], i as u8 + 1);
            }
            Asker::Child => {
                let (mut responder, peer) = Responder::create(layout).unwrap();
                sender.send(&child.0, layout, peer.into());
                let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
                responder
                    .reply(request.seq, &answer(&buf[..request.len]))
                    .unwrap();
                // The child drops its requester when it has the reply.
                assert_eq!(
                    responder.recv_timeout(GUARD, &mut buf),
                    Err(RecvTimeoutError::Disconnected)
                );
            }
        }
        after_first.get_or_insert_with(transfer::open_count);
    }
    assert!(transfer::open_count() <= after_first.unwrap() + transfer::SLACK);
    drop(sender);
    assert!(child.0.wait().unwrap().success());
}

/// The replacement of a killed responder is served, whatever the old handle still does.
fn an_old_disconnect_handle_does_nothing_to_a_replacement() {
    let (mut requester, peer) = Requester::create(layout()).unwrap();
    let mut old = spawn_answering(&peer, &["hang", "answers"]);
    let seq = requester.send(&[1]).unwrap();
    assert_eq!(old.line_from_child(), "took");
    drop(old);
    let handle = requester.disconnect_handle();
    handle.disconnect();
    let mut buf = [0; 64];
    assert_eq!(
        requester.recv(seq, &mut buf),
        Err(RecvReplyError::Disconnected)
    );

    requester.restart();
    let mut new = spawn_answering(&peer, &["echo"]);
    assert_eq!(new.line_from_child(), "ready");
    handle.disconnect();
    let again = requester.send(&[7]).unwrap();
    assert_eq!(requester.recv_timeout(again, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 8);
    drop(requester);
    new.succeeds();
}

fn a_child_of_another_layout_or_side_is_refused(asker: Asker) {
    for role in ["wrong-layout", "wrong-side"] {
        let args = [role, asker.child_part()];
        match asker {
            Asker::Parent => {
                let (_requester, peer) = Requester::create(layout()).unwrap();
                spawn_answering(&peer, &args).succeeds();
            }
            Asker::Child => {
                let (_responder, peer) = Responder::create(layout()).unwrap();
                spawn_asking(&peer, &args).succeeds();
            }
        }
    }
}

/// A test that runs once for each asker.
type ForEachAsker = (&'static str, fn(Asker));

fn run(name: &str, failed: &mut u32, test: impl FnOnce() + std::panic::UnwindSafe) {
    match std::panic::catch_unwind(test) {
        Ok(()) => println!("test {name} ... ok"),
        Err(_) => {
            println!("test {name} ... FAILED");
            *failed += 1;
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("child") {
        std::process::exit(child(&args));
    }
    guard(600);
    let mut failed = 0;
    let both: &[ForEachAsker] = &[
        (
            "a_killed_child_never_hangs_a_wait_with_a_deadline",
            a_killed_child_never_hangs_a_wait_with_a_deadline,
        ),
        (
            "a_disconnect_ends_the_wait_on_a_killed_child",
            a_disconnect_ends_the_wait_on_a_killed_child,
        ),
        (
            "a_killed_parent_leaves_the_childs_wait_to_end",
            a_killed_parent_leaves_the_childs_wait_to_end,
        ),
        (
            "exchanges_sent_to_a_running_child_leave_nothing_open",
            exchanges_sent_to_a_running_child_leave_nothing_open,
        ),
        (
            "a_child_of_another_layout_or_side_is_refused",
            a_child_of_another_layout_or_side_is_refused,
        ),
    ];
    for asker in BOTH {
        for case in CASES {
            let name = format!("{} ({asker:?} asks)", case.name);
            run(&name, &mut failed, || run_case(case, asker));
        }
        for (name, test) in both {
            run(&format!("{name} ({asker:?} asks)"), &mut failed, || test(asker));
        }
    }
    run(
        "a_restart_supersedes_the_old_child_and_a_new_one_answers",
        &mut failed,
        a_restart_supersedes_the_old_child_and_a_new_one_answers,
    );
    run(
        "an_old_disconnect_handle_does_nothing_to_a_replacement",
        &mut failed,
        an_old_disconnect_handle_does_nothing_to_a_replacement,
    );
    std::process::exit(i32::from(failed != 0));
}
