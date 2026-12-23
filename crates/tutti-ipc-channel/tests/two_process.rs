//! Two processes over a channel. The test binary is its own child: `two_process child <role>`. A
//! child reads its handles from the first line of its standard input.

use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use tutti_ipc_channel::{
    HandleReceiver, HandleSender, Handles, MAX_HANDLES, OwnedHandle, Receiver, RecvError,
    SendError, Sender, channel, open,
};
use tutti_ipc_exchange::{Layout, Requester, Responder};

#[cfg(unix)]
use std::os::fd::AsFd;

const MAX: usize = 8 << 20;
/// A hang guard for one wait, generous.
const LONG: Duration = Duration::from_secs(60);
const MESSAGES: usize = 300;
const LINES: usize = 100;

fn layout() -> Layout {
    Layout::new(16, 16, 2).unwrap()
}

/// A hang guard: generous, only for a test that would otherwise never end.
fn guard(seconds: u64) {
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(seconds));
        eprintln!("hang guard: no test or child takes {seconds} s");
        std::process::exit(2);
    });
}

/// Rust ignores `SIGPIPE`; a host that is not written in Rust may not. Undone here, so that a
/// write that raises it kills the process.
fn default_sigpipe() {
    // SAFETY: sets the default disposition; no handler runs Rust code.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

/// Runs `wait` on another thread and fails if it does not come back.
fn finish<T: Send + 'static>(wait: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (done, result) = mpsc::channel();
    thread::spawn(move || done.send(wait()));
    result
}

/// The length of message `index`: empty, small, around a word, and larger than any OS buffer.
fn length(index: usize) -> usize {
    const SIZES: [usize; 10] = [0, 1, 7, 8, 9, 100, 4096, 65_537, 1 << 20, 4 << 20];
    if index % 37 == 36 {
        SIZES[9]
    } else {
        SIZES[(index * 7 + index / 5) % 9]
    }
}

/// The bytes of message `index` in direction `way`: a fixed-seed xorshift.
fn body(way: u64, index: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15 ^ (way << 32) ^ index as u64;
    (0..length(index))
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// `count` pipes: the read ends, and the write ends as handles to send.
fn pipes(count: usize) -> (Vec<PipeReader>, Vec<OwnedHandle>) {
    (0..count)
        .map(|_| std::io::pipe().unwrap())
        .map(|(reader, writer)| (reader, OwnedHandle::from(writer)))
        .unzip()
}

/// Everything written to the pipe; ends only when every copy of the write end is closed.
fn drain(mut reader: PipeReader) -> String {
    finish(move || {
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        text
    })
    .recv_timeout(LONG)
    .expect("a copy of the write end is still open")
}

/// A child with the channel's other end; killed when dropped.
struct Peer {
    child: Child,
    /// Kept, as an app that may spawn again keeps it.
    _command: Command,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl Peer {
    fn line(&mut self) -> String {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        line.trim_end().to_owned()
    }

    fn succeeds(&mut self) {
        self.stdin = None;
        let status = self.child.wait().unwrap();
        assert!(status.success(), "the child failed: {status}");
    }

    fn kill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn command(role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["child", role])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    command
}

fn spawn(role: &str, max_len: usize) -> (HandleSender, Receiver, Peer) {
    let (sender, receiver, child_end) = channel(max_len).unwrap();
    let mut command = command(role);
    let share = child_end.share_with(&mut command);
    let mut child = command.spawn().unwrap();
    let handles = share.handles(&child).unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{handles}").unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    let peer = Peer {
        child,
        _command: command,
        stdin: Some(stdin),
        stdout,
    };
    (sender, receiver, peer)
}

fn next(receiver: &mut Receiver) -> Vec<u8> {
    let mut message = Vec::new();
    receiver.recv(&mut message).unwrap();
    message
}

fn disconnected(receiver: &mut Receiver) {
    let mut message = vec![1];
    let result = receiver.recv(&mut message);
    assert!(matches!(result, Err(RecvError::Disconnected)), "{result:?}");
    assert!(message.is_empty());
}

fn send_is_disconnected(result: Result<(), SendError>) {
    assert!(matches!(result, Err(SendError::Disconnected)), "{result:?}");
}

// ---- the children ----

fn read_line() -> String {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    line.trim_end().to_owned()
}

fn child_open(handles: Handles, max_len: usize) -> (Sender, HandleReceiver) {
    open(handles, max_len).unwrap()
}

fn child(role: &str) {
    if role == "sleeper" {
        // Lives until its standard input closes.
        let mut rest = Vec::new();
        std::io::stdin().read_to_end(&mut rest).unwrap();
        println!("sleeper done");
        return;
    }
    if role == "middle" {
        middle();
        return;
    }
    let text = read_line();
    let handles: Handles = text.parse().unwrap();
    match role {
        "stream" => stream_child(handles),
        "handles" => handles_child(handles),
        "exchange" => exchange_child(handles),
        "refuse" => refuse_child(handles),
        "idle" => {
            let (mut sender, _receiver) = child_open(handles, MAX);
            sender.send(b"ready").unwrap();
            read_line();
        }
        "orphan" => {
            let (mut sender, mut receiver) = child_open(handles, MAX);
            let mut message = Vec::new();
            receiver.recv(&mut message).unwrap();
            println!("ready");
            let result = receiver.recv(&mut message);
            assert!(matches!(result, Err(RecvError::Disconnected)), "{result:?}");
            // The parent's two pipes close one after the other as it exits, so the first sends may still be taken. If its
            // end never closed, a send would block on the full pipe, and the test would say the orphan hangs.
            let result = loop {
                let result = sender.send(b"anyone?");
                if result.is_err() {
                    break result;
                }
            };
            send_is_disconnected(result);
            println!("ok");
        }
        "spawns" => {
            let (mut sender, receiver) = child_open(handles, MAX);
            // Not waited for: it must outlive this process.
            #[allow(clippy::zombie_processes)]
            Command::new(std::env::current_exe().unwrap())
                .args(["child", "sleeper"])
                .spawn()
                .unwrap();
            sender.send(b"spawned").unwrap();
            // Exit without the ends' own shutdown: only closing the descriptors ends the channel.
            std::mem::forget((sender, receiver));
        }
        "drops-sender" => {
            let (sender, mut receiver) = child_open(handles, MAX);
            // Alive throughout: it must not keep what is dropped open.
            let _shutdown = receiver.shutdown_handle();
            drop(sender);
            let mut message = Vec::new();
            receiver.recv(&mut message).unwrap();
            assert_eq!(message, b"still here");
        }
        "drops-receiver" => {
            let (mut sender, receiver) = child_open(handles, MAX);
            let _shutdown = receiver.shutdown_handle();
            drop(receiver);
            println!("dropped");
            read_line();
            sender.send(b"still here").unwrap();
        }
        "twice" => twice_child(&text),
        "raw" => raw_child(&text),
        other => panic!("unknown child {other}"),
    }
}

/// Refuses what is not the channel's two handles without taking either, then opens them once.
fn twice_child(text: &str) {
    let (read, write) = text.split_once(':').unwrap();
    let refused = |text: String| {
        assert!(open(text.parse().unwrap(), MAX).is_err(), "{text}");
    };
    for one in [read, write] {
        refused(format!("{one}:{one}"));
        for other in ["0", "999999"] {
            refused(format!("{one}:{other}"));
            refused(format!("{other}:{one}"));
        }
    }
    // An inherited descriptor that is no socket.
    #[cfg(unix)]
    {
        // SAFETY: duplicates standard input; the copy is left to the process's exit.
        let pipe = unsafe { libc::fcntl(0, libc::F_DUPFD, 3) };
        assert!(pipe > 2);
        refused(format!("{read}:{pipe}"));
        refused(format!("{pipe}:{write}"));
    }
    let (mut sender, _receiver) = child_open(text.parse().unwrap(), MAX);
    refused(text.to_owned());
    sender.send(b"once").unwrap();
}

fn stream_child(handles: Handles) {
    let (mut sender, mut receiver) = child_open(handles, MAX);
    let sending = thread::spawn(move || {
        for index in 0..MESSAGES {
            sender.send(&body(2, index)).unwrap();
        }
    });
    let mut message = Vec::new();
    for index in 0..MESSAGES {
        assert!(receiver.recv(&mut message).unwrap().is_empty());
        assert!(message == body(1, index), "message {index}");
        // The standard streams are the child's own to use.
        if index < LINES {
            println!("noise {index}");
            assert_eq!(read_line(), format!("line {index}"));
        }
    }
    sending.join().unwrap();
}

fn handles_child(handles: Handles) {
    let (mut sender, mut receiver) = child_open(handles, MAX);
    let mut message = Vec::new();
    loop {
        let arrived = receiver.recv(&mut message).unwrap();
        let Some((&count, name)) = message.split_first() else {
            break;
        };
        assert_eq!(arrived.len(), usize::from(count));
        let name = std::str::from_utf8(name).unwrap();
        for (position, handle) in arrived.into_iter().enumerate() {
            #[cfg(unix)]
            assert!(
                rustix::io::fcntl_getfd(&handle)
                    .unwrap()
                    .contains(rustix::io::FdFlags::CLOEXEC),
                "inheritable"
            );
            #[cfg(windows)]
            assert!(!inheritable(&handle), "inheritable");
            write!(PipeWriter::from(handle), "{name} {position}").unwrap();
        }
    }
    sender.send(b"done").unwrap();
}

#[cfg(windows)]
fn inheritable(handle: &OwnedHandle) -> bool {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{GetHandleInformation, HANDLE_FLAG_INHERIT};
    let mut flags = 0;
    // SAFETY: an open handle and a writable flag word.
    let ok = unsafe { GetHandleInformation(handle.as_raw_handle().cast(), &mut flags) };
    assert_ne!(ok, 0);
    flags & HANDLE_FLAG_INHERIT != 0
}

fn exchange_child(handles: Handles) {
    let (mut sender, mut receiver) = child_open(handles, MAX);
    let mut message = Vec::new();
    let arrived = receiver.recv(&mut message).unwrap();
    let mut responder = Responder::open_owned(arrived, layout()).unwrap();
    let mut buf = [0; 16];
    let request = responder.recv_timeout(LONG, &mut buf).unwrap();
    responder
        .reply(request.seq, &buf[..request.len].to_ascii_uppercase())
        .unwrap();
    sender.send(b"replied").unwrap();
}

fn refuse_child(handles: Handles) {
    let (mut sender, mut receiver) = child_open(handles, 8);
    let mut message = Vec::new();
    for len in [9, 1 << 20] {
        let result = receiver.recv(&mut message);
        assert!(
            matches!(result, Err(RecvError::TooLong { len: l, max: 8 }) if l == len),
            "{result:?}"
        );
        assert_eq!(message.capacity(), 0, "nothing allocated");
        sender.send(b"refused").unwrap();
    }
    // Exactly the limit is taken, with its handle and no other.
    let arrived = receiver.recv(&mut message).unwrap();
    assert_eq!(message, b"12345678");
    assert_eq!(arrived.len(), 1);
    for handle in arrived {
        write!(PipeWriter::from(handle), "kept").unwrap();
    }
    sender.send(b"taken").unwrap();
}

/// Writes bytes of its own choosing to the channel without opening it.
fn raw_child(handles: &str) {
    let number: usize = handles.rsplit(':').next().unwrap().parse().unwrap();
    let what = read_line();
    let head = |len: u32, count: u32| [len.to_le_bytes(), count.to_le_bytes()].concat();
    let bytes = match what.as_str() {
        "half a head" => head(100, 0)[..3].to_vec(),
        "part of a body" => [head(100, 0), vec![7; 10]].concat(),
        "a handle to the parent" => [head(0, 1), vec![0; 8]].concat(),
        "a descriptor to the parent" => return send_descriptor(number, &head(0, 1)),
        "an unannounced descriptor" => return send_descriptor(number, &head(0, 0)),
        other => panic!("unknown {other}"),
    };
    raw_write(number, &bytes);
}

#[cfg(unix)]
fn raw_write(number: usize, bytes: &[u8]) {
    // SAFETY: the inherited descriptor, open until this process exits.
    let fd = unsafe { std::os::fd::BorrowedFd::borrow_raw(number as i32) };
    assert_eq!(rustix::io::write(fd, bytes).unwrap(), bytes.len());
}

#[cfg(windows)]
fn raw_write(number: usize, bytes: &[u8]) {
    use std::os::windows::io::FromRawHandle;
    // SAFETY: the duplicated handle, open until this process exits; not dropped here.
    let file = unsafe { std::fs::File::from_raw_handle(number as _) };
    std::mem::ManuallyDrop::new(file).write_all(bytes).unwrap();
}

/// Sends a whole, empty message with a pipe's write end beside it, and waits for the other side to
/// close that too.
#[cfg(unix)]
fn send_descriptor(number: usize, bytes: &[u8]) {
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
    use std::mem::MaybeUninit;

    // SAFETY: the inherited descriptor, open until this process exits.
    let socket = unsafe { std::os::fd::BorrowedFd::borrow_raw(number as i32) };
    let (reader, writer) = std::io::pipe().unwrap();
    let fds = [writer.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
    sendmsg(
        socket,
        &[std::io::IoSlice::new(bytes)],
        &mut control,
        SendFlags::empty(),
    )
    .unwrap();
    drop(writer);
    assert_eq!(drain(reader), "");
}

#[cfg(windows)]
fn send_descriptor(_number: usize, _bytes: &[u8]) {
    unreachable!("Windows passes no descriptors")
}

/// A parent of its own: spawns `orphan` and waits to be killed.
fn middle() {
    let (mut sender, _receiver, child_end) = channel(MAX).unwrap();
    let mut command = command("orphan");
    // The orphan writes to the test directly.
    command.stdout(Stdio::inherit());
    let share = child_end.share_with(&mut command);
    // Never waited for: this process is killed first.
    #[allow(clippy::zombie_processes)]
    let mut child = command.spawn().unwrap();
    let handles = share.handles(&child).unwrap();
    writeln!(child.stdin.as_mut().unwrap(), "{handles}").unwrap();
    sender.send(b"hello").unwrap();
    read_line();
}

// ---- the tests ----

fn messages_keep_order_and_boundaries_both_ways_at_once() {
    let (mut sender, mut receiver, mut peer) = spawn("stream", MAX);
    let sending = thread::spawn(move || {
        for index in 0..MESSAGES {
            sender.send(&body(1, index)).unwrap();
        }
        sender
    });
    let mut stdin = peer.stdin.take().unwrap();
    let mut lines = String::new();
    for index in 0..LINES {
        lines += &format!("line {index}\n");
    }
    stdin.write_all(lines.as_bytes()).unwrap();
    let receiving = finish(move || {
        let mut message = Vec::new();
        for index in 0..MESSAGES {
            receiver.recv(&mut message).unwrap();
            assert!(message == body(2, index), "message {index}");
        }
    });
    for index in 0..LINES {
        assert_eq!(peer.line(), format!("noise {index}"));
    }
    receiving.recv_timeout(LONG).expect("the child's messages");
    sending.join().unwrap();
    peer.succeeds();
}

fn handles_arrive_with_their_message_and_none_stays_open() {
    let (mut sender, mut receiver, mut peer) = spawn("handles", MAX);
    // All sent before any is looked at: each must come with its own message.
    let mut expected = Vec::new();
    for (index, count) in [0, 1, 0, MAX_HANDLES, 2, 0, 1].into_iter().enumerate() {
        let (readers, writers) = pipes(count);
        let mut message = vec![count as u8];
        write!(message, "m{index}").unwrap();
        sender.send_with_handles(&message, &writers).unwrap();
        for (position, reader) in readers.into_iter().enumerate() {
            expected.push((reader, format!("m{index} {position}")));
        }
    }
    sender.send(b"").unwrap();
    assert_eq!(next(&mut receiver), b"done");
    for (reader, text) in expected {
        assert_eq!(drain(reader), text);
    }
    peer.succeeds();
}

fn an_exchange_sent_to_a_running_child_answers() {
    let (mut sender, mut receiver, mut peer) = spawn("exchange", MAX);
    let (mut requester, theirs) = Requester::create(layout()).unwrap();
    let handles: Vec<_> = theirs.into();
    assert_eq!(handles.len(), if cfg!(windows) { 3 } else { 1 });
    sender.send_with_handles(b"exchange", &handles).unwrap();
    drop(handles);
    let seq = requester.send(b"ping").unwrap();
    let mut reply = [0; 16];
    let len = requester.recv_timeout(seq, LONG, &mut reply).unwrap();
    assert_eq!(&reply[..len], b"PING");
    assert_eq!(next(&mut receiver), b"replied");
    peer.succeeds();
}

fn too_many_handles_are_refused_and_nothing_is_sent() {
    let (mut sender, mut receiver, mut peer) = spawn("handles", MAX);
    let (_readers, writers) = pipes(MAX_HANDLES + 1);
    let result = sender.send_with_handles(b"\0no", &writers);
    assert!(
        matches!(result, Err(SendError::TooManyHandles { count }) if count == MAX_HANDLES + 1),
        "{result:?}"
    );
    sender.send(b"").unwrap();
    assert_eq!(next(&mut receiver), b"done");
    peer.succeeds();
}

fn a_too_long_message_is_refused_and_its_handles_closed() {
    let (mut sender, mut receiver, mut peer) = spawn("refuse", MAX);
    for len in [9, 1 << 20] {
        let (mut readers, writers) = pipes(1);
        let reader = readers.remove(0);
        sender.send_with_handles(&vec![1; len], &writers).unwrap();
        drop(writers);
        assert_eq!(next(&mut receiver), b"refused");
        // The child is alive and waiting: its copy is closed, not waiting for its exit.
        assert_eq!(drain(reader), "");
    }
    let (mut readers, writers) = pipes(1);
    let reader = readers.remove(0);
    sender.send_with_handles(b"12345678", &writers).unwrap();
    drop(writers);
    assert_eq!(next(&mut receiver), b"taken");
    assert_eq!(drain(reader), "kept");
    peer.succeeds();
}

fn a_killed_child_is_disconnected() {
    let (mut sender, mut receiver, mut peer) = spawn("idle", MAX);
    assert_eq!(next(&mut receiver), b"ready");
    let waiting = finish(move || {
        disconnected(&mut receiver);
        receiver
    });
    peer.kill();
    let mut receiver = waiting.recv_timeout(LONG).expect("recv did not end");
    disconnected(&mut receiver);
    send_is_disconnected(sender.send(b"gone"));
    send_is_disconnected(sender.send(&vec![0; 4 << 20]));
}

fn a_killed_parent_is_disconnected() {
    let mut command = command("middle");
    let mut middle = command.spawn().unwrap();
    let stdin = middle.stdin.take();
    let mut stdout = BufReader::new(middle.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), "ready");
    middle.kill().unwrap();
    middle.wait().unwrap();
    let rest = finish(move || {
        let mut rest = String::new();
        stdout.read_to_string(&mut rest).unwrap();
        rest
    });
    assert_eq!(
        rest.recv_timeout(LONG)
            .expect("the orphan hangs")
            .trim_end(),
        "ok"
    );
    drop(stdin);
}

fn a_message_cut_short_is_truncated() {
    for what in ["half a head", "part of a body"] {
        let (_sender, mut receiver, mut peer) = spawn("raw", MAX);
        writeln!(peer.stdin.as_mut().unwrap(), "{what}").unwrap();
        peer.succeeds();
        let mut message = Vec::new();
        let result = receiver.recv(&mut message);
        assert!(
            matches!(result, Err(RecvError::Truncated)),
            "{what}: {result:?}"
        );
        assert!(message.is_empty(), "{what}");
        disconnected(&mut receiver);
    }
}

fn a_parent_takes_no_handles() {
    let mut whats = vec!["a handle to the parent"];
    if cfg!(unix) {
        whats.push("a descriptor to the parent");
        whats.push("an unannounced descriptor");
    }
    for what in whats {
        let (_sender, mut receiver, mut peer) = spawn("raw", MAX);
        writeln!(peer.stdin.as_mut().unwrap(), "{what}").unwrap();
        let mut message = Vec::new();
        let result = receiver.recv(&mut message);
        assert!(
            matches!(result, Err(RecvError::Malformed)),
            "{what}: {result:?}"
        );
        disconnected(&mut receiver);
        // Waits, with a descriptor, for this process to have closed its copy.
        peer.succeeds();
    }
}

fn nothing_started_later_keeps_the_channel() {
    let (_sender, mut receiver, child_end) = channel(MAX).unwrap();
    let mut command = command("spawns");
    let share = child_end.share_with(&mut command);
    let mut child = command.spawn().unwrap();
    // Another child of the parent, started while the channel is being set up and alive throughout.
    let mut bystander = self::command("sleeper").spawn().unwrap();
    let handles = share.handles(&child).unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{handles}").unwrap();
    assert_eq!(next(&mut receiver), b"spawned");
    assert!(child.wait().unwrap().success());
    let ended = finish(move || disconnected(&mut receiver));
    ended
        .recv_timeout(LONG)
        .expect("a process started later holds the channel");
    drop(stdin);
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim_end(), "sleeper done", "it was alive until now");
    drop(bystander.stdin.take());
    assert!(bystander.wait().unwrap().success());
}

fn a_dropped_sender_ends_the_peers_recv() {
    let (mut sender, mut receiver, mut peer) = spawn("drops-sender", MAX);
    let ended = finish(move || disconnected(&mut receiver));
    ended
        .recv_timeout(LONG)
        .expect("the child dropped its sender");
    // The other direction goes on.
    sender.send(b"still here").unwrap();
    peer.succeeds();
}

fn a_dropped_receiver_ends_the_peers_send() {
    let (mut sender, mut receiver, mut peer) = spawn("drops-receiver", MAX);
    assert_eq!(peer.line(), "dropped");
    send_is_disconnected(sender.send(b"nobody"));
    // The other direction goes on.
    writeln!(peer.stdin.as_mut().unwrap()).unwrap();
    assert_eq!(next(&mut receiver), b"still here");
    peer.succeeds();
}

fn a_child_end_never_shared_is_disconnected() {
    let (mut sender, mut receiver, child_end) = channel(MAX).unwrap();
    drop(child_end);
    disconnected(&mut receiver);
    send_is_disconnected(sender.send(b"nobody"));
}

fn a_channel_opens_once() {
    let (_sender, mut receiver, mut peer) = spawn("twice", MAX);
    assert_eq!(next(&mut receiver), b"once");
    peer.succeeds();
}

fn shutdown_ends_a_blocked_recv_and_send() {
    let (mut sender, mut receiver, _peer) = spawn("idle", MAX);
    assert_eq!(next(&mut receiver), b"ready");
    let shutdown = receiver.shutdown_handle();
    let receiving = finish(move || {
        disconnected(&mut receiver);
        receiver
    });
    let sending = finish(move || {
        // More than any buffer holds, to a child that reads nothing.
        send_is_disconnected(sender.send(&vec![0; 64 << 20]));
        sender
    });
    // Only so that both are likely to be blocked; the outcome is the same if not.
    thread::sleep(Duration::from_millis(100));
    shutdown.shutdown();
    let mut receiver = receiving.recv_timeout(LONG).expect("recv did not end");
    let mut sender = sending.recv_timeout(LONG).expect("send did not end");
    disconnected(&mut receiver);
    send_is_disconnected(sender.send(b"after"));
}

fn main() {
    default_sigpipe();
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("child") {
        guard(120);
        child(&args[2]);
        return;
    }
    guard(300);
    let tests: [(&str, fn()); 15] = [
        (
            "messages_keep_order_and_boundaries_both_ways_at_once",
            messages_keep_order_and_boundaries_both_ways_at_once,
        ),
        (
            "handles_arrive_with_their_message_and_none_stays_open",
            handles_arrive_with_their_message_and_none_stays_open,
        ),
        (
            "an_exchange_sent_to_a_running_child_answers",
            an_exchange_sent_to_a_running_child_answers,
        ),
        (
            "too_many_handles_are_refused_and_nothing_is_sent",
            too_many_handles_are_refused_and_nothing_is_sent,
        ),
        (
            "a_too_long_message_is_refused_and_its_handles_closed",
            a_too_long_message_is_refused_and_its_handles_closed,
        ),
        (
            "a_killed_child_is_disconnected",
            a_killed_child_is_disconnected,
        ),
        (
            "a_killed_parent_is_disconnected",
            a_killed_parent_is_disconnected,
        ),
        (
            "a_message_cut_short_is_truncated",
            a_message_cut_short_is_truncated,
        ),
        ("a_parent_takes_no_handles", a_parent_takes_no_handles),
        (
            "nothing_started_later_keeps_the_channel",
            nothing_started_later_keeps_the_channel,
        ),
        (
            "a_dropped_sender_ends_the_peers_recv",
            a_dropped_sender_ends_the_peers_recv,
        ),
        (
            "a_dropped_receiver_ends_the_peers_send",
            a_dropped_receiver_ends_the_peers_send,
        ),
        (
            "a_child_end_never_shared_is_disconnected",
            a_child_end_never_shared_is_disconnected,
        ),
        ("a_channel_opens_once", a_channel_opens_once),
        (
            "shutdown_ends_a_blocked_recv_and_send",
            shutdown_ends_a_blocked_recv_and_send,
        ),
    ];
    let mut failed = 0;
    for (name, test) in tests {
        match std::panic::catch_unwind(test) {
            Ok(()) => println!("test {name} ... ok"),
            Err(_) => {
                println!("test {name} ... FAILED");
                failed += 1;
            }
        }
    }
    std::process::exit(i32::from(failed != 0));
}
