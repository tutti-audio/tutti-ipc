use std::io::{BufRead, BufReader, Write};
use std::os::fd::IntoRawFd;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::Duration;

use rustix::io::{FdFlags, fcntl_setfd};
use tutti_ipc_exchange::{Handles, Layout, PeerHandles, Requester, Responder, channel};

/// A wait that must end because of an event gets this long: a hang guard, never a measure.
const GUARD: Duration = Duration::from_secs(60);

const EXCHANGES: usize = 64;

fn layout() -> Layout {
    Layout::new(16, 16, 2).unwrap()
}

/// The descriptors this process has open, the one that lists them among them.
fn open_count() -> usize {
    std::fs::read_dir("/dev/fd").unwrap().count()
}

fn round_trip(requester: &mut Requester, responder: &mut Responder) {
    let mut buf = [0; 16];
    let seq = requester.send(&[1]).unwrap();
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    responder.reply(request.seq, &[buf[0] + 1]).unwrap();
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 2);
}

/// Both ends of an exchange in this process, the second built from what `create` returned.
fn both_ends(parent_asks: bool) -> (Requester, Responder) {
    let before = open_count();
    if parent_asks {
        let (requester, peer) = Requester::create(layout()).unwrap();
        assert_eq!(open_count(), before + 1, "a PeerHandles is the region's");
        let responder = Responder::open_owned(peer.into(), layout()).unwrap();
        (requester, responder)
    } else {
        let (responder, peer) = Responder::create(layout()).unwrap();
        assert_eq!(open_count(), before + 1, "a PeerHandles is the region's");
        let requester = Requester::open_owned(peer.into(), layout()).unwrap();
        (requester, responder)
    }
}

/// Neither end of an exchange keeps a descriptor, however it was made.
fn exchanges_in_one_process_keep_nothing_open() {
    let baseline = open_count();
    let mut pairs = Vec::new();
    for i in 0..EXCHANGES {
        pairs.push(both_ends(i % 2 == 0));
        pairs.push(channel(layout()).unwrap());
        assert_eq!(open_count(), baseline, "after {} exchanges", 2 * (i + 1));
    }
    for (requester, responder) in &mut pairs {
        round_trip(requester, responder);
    }
    assert_eq!(open_count(), baseline);
}

/// Ends the child when dropped, so a failed test leaves nothing running.
struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn line(from: &mut BufReader<ChildStdout>) -> String {
    let mut line = String::new();
    assert_ne!(from.read_line(&mut line).unwrap(), 0, "the child left");
    line.trim().to_owned()
}

enum Ours {
    Requester(Requester),
    Responder(Responder),
}

/// A child inherits `EXCHANGES` exchanges: the parent keeps no descriptor of any once it has
/// dropped what `create` returned, though the `Command` lives on, and the child none once it has
/// opened its ends.
fn exchanges_with_a_child_keep_nothing_open(parent_asks: bool) {
    let baseline = open_count();
    let part = if parent_asks { "answers" } else { "asks" };
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", part]);
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut ends = Vec::new();
    let peers: Vec<PeerHandles> = (0..EXCHANGES)
        .map(|_| {
            let (end, peer) = if parent_asks {
                let (requester, peer) = Requester::create(layout()).unwrap();
                (Ours::Requester(requester), peer)
            } else {
                let (responder, peer) = Responder::create(layout()).unwrap();
                (Ours::Responder(responder), peer)
            };
            ends.push(end);
            peer
        })
        .collect();
    let shares: Vec<_> = peers
        .iter()
        .map(|peer| peer.share_with(&mut command).unwrap())
        .collect();
    assert_eq!(open_count(), baseline + 2 * EXCHANGES);
    drop(peers);
    assert_eq!(
        open_count(),
        baseline + EXCHANGES,
        "a Share is the region's"
    );

    let mut child = Kill(command.spawn().unwrap());
    let handles: Vec<String> = shares
        .into_iter()
        .map(|share| share.handles(&child.0).unwrap().to_string())
        .collect();
    let mut stdin = child.0.stdin.take().unwrap();
    writeln!(stdin, "{}", handles.join(" ")).unwrap();
    let mut stdout = BufReader::new(child.0.stdout.take().unwrap());
    // The two pipes to the child.
    assert_eq!(open_count(), baseline + 2);

    let counts = line(&mut stdout);
    let counts: Vec<usize> = counts.split(' ').map(|n| n.parse().unwrap()).collect();
    let (before, after) = (counts[0], counts[1]);
    assert_eq!(
        before - after,
        EXCHANGES,
        "the child closed what it inherited"
    );

    let mut buf = [0; 16];
    for end in &mut ends {
        match end {
            Ours::Requester(requester) => {
                let seq = requester.send(&[1]).unwrap();
                assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
                assert_eq!(buf[0], 2);
            }
            Ours::Responder(responder) => {
                let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
                responder.reply(request.seq, &[buf[0] + 1]).unwrap();
                assert_eq!(line(&mut stdout), "replied");
            }
        }
    }
    drop((stdin, stdout));
    assert!(child.0.wait().unwrap().success(), "the child failed");
    drop((child, command));
    assert_eq!(open_count(), baseline);
}

/// Opens the exchanges named on the standard input, says how many descriptors it had before and
/// has after, and asks or answers once on each.
fn child(part: &str) {
    let mut text = String::new();
    std::io::stdin().read_line(&mut text).unwrap();
    let handles: Vec<Handles> = text
        .split_whitespace()
        .map(|handles| handles.parse().unwrap())
        .collect();
    assert_eq!(handles.len(), EXCHANGES);
    let before = open_count();
    let mut buf = [0; 16];
    let say = |text: String| {
        println!("{text}");
        std::io::stdout().flush().unwrap();
    };
    if part == "answers" {
        let mut ends: Vec<_> = handles
            .into_iter()
            .map(|handles| Responder::open(handles, layout()).unwrap())
            .collect();
        say(format!("{before} {}", open_count()));
        for responder in &mut ends {
            let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
            responder.reply(request.seq, &[buf[0] + 1]).unwrap();
        }
    } else {
        let mut ends: Vec<_> = handles
            .into_iter()
            .map(|handles| Requester::open(handles, layout()).unwrap())
            .collect();
        say(format!("{before} {}", open_count()));
        for requester in &mut ends {
            let seq = requester.send(&[1]).unwrap();
            assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
            assert_eq!(buf[0], 2);
            say("replied".to_owned());
        }
    }
    // The parent closes the pipe once it has seen every exchange work.
    std::io::stdin().read_line(&mut text).unwrap();
}

/// A handle of the region, as a child inherits it, opens in this process and is closed by it.
fn an_opened_number_is_closed() {
    let baseline = open_count();
    let (mut requester, peer) = Requester::create(layout()).unwrap();
    let region = peer.try_clone_to_owned().unwrap().remove(0);
    drop(peer);
    fcntl_setfd(&region, FdFlags::empty()).unwrap();
    let text = format!("{}:-:-", region.into_raw_fd());
    let mut responder = Responder::open(text.parse().unwrap(), layout()).unwrap();
    assert_eq!(open_count(), baseline);
    assert!(Responder::open(text.parse().unwrap(), layout()).is_err());
    round_trip(&mut requester, &mut responder);
}

pub(super) fn main() {
    let args: Vec<String> = std::env::args().collect();
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(600));
        eprintln!("hang guard: no test or child takes 600 s");
        std::process::exit(2);
    });
    if args.get(1).map(String::as_str) == Some("child") {
        return child(&args[2]);
    }
    exchanges_in_one_process_keep_nothing_open();
    println!("test exchanges_in_one_process_keep_nothing_open ... ok");
    an_opened_number_is_closed();
    println!("test an_opened_number_is_closed ... ok");
    for parent_asks in [true, false] {
        exchanges_with_a_child_keep_nothing_open(parent_asks);
        println!(
            "test exchanges_with_a_child_keep_nothing_open (parent asks: {parent_asks}) ... ok"
        );
    }
}
