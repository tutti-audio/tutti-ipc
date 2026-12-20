use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use tutti_ipc_exchange::{
    Handles, Layout, OpenError, RecvReplyTimeoutError, ReplyError, Requester, Responder,
};

/// A wait that must end because of an event gets this long: a hang guard, never a measure.
const GUARD: Duration = Duration::from_secs(60);

fn layout() -> Layout {
    Layout::new(64, 64, 8).unwrap()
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
        writeln!(self.stdin).unwrap();
        self.stdin.flush().unwrap();
    }

    fn line_from_child(&mut self) -> String {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        line.trim().to_owned()
    }
}

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_child(requester: &Requester, role: &str) -> Kill {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", role]);
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let share = requester.share_with(&mut command).unwrap();
    let mut child = command.spawn().unwrap();
    // The handles are the first line the child reads from its standard input.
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

fn say(text: &str) {
    println!("{text}");
    std::io::stdout().flush().unwrap();
}

fn hold() {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
}

// ---- the children ----

fn child(args: &[String]) -> i32 {
    guard(120);
    let handles: Handles = {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        line.trim().parse().unwrap()
    };
    if args[2] == "wrong-layout" {
        let refused = Responder::open(handles, Layout::new(64, 64, 16).unwrap());
        return i32::from(!matches!(
            refused,
            Err(OpenError::Region(tutti_ipc_shm::OpenError::Layout { .. }))
        ));
    }
    let mut responder = Responder::open(handles, layout()).unwrap();
    let mut buf = [0; 64];
    match args[2].as_str() {
        // Answers every request until the requester goes away.
        "echo" => {
            say("ready");
            loop {
                match responder.recv_timeout(GUARD, &mut buf) {
                    Ok(request) => match responder.reply(request.seq, &answer(&buf[..request.len])) {
                        Ok(()) => {}
                        // The requester left with requests still outstanding.
                        Err(ReplyError::Disconnected) => return 0,
                        Err(_) => return 1,
                    },
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return 0,
                    Err(_) => return 1,
                }
            }
        }
        // Holds the reply to "slow" until told, then sends it.
        "late" => {
            say("ready");
            loop {
                match responder.recv_timeout(GUARD, &mut buf) {
                    Ok(request) => {
                        if &buf[..request.len] == b"slow" {
                            say("took");
                            hold();
                        }
                        match responder.reply(request.seq, &answer(&buf[..request.len])) {
                            Ok(()) => {}
                            Err(ReplyError::Disconnected) => return 0,
                            Err(_) => return 1,
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return 0,
                    Err(_) => return 1,
                }
            }
        }
        // Waits to be told, then takes the newest of the requests that piled up.
        "skipper" => {
            say("ready");
            hold();
            let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
            if request.skipped != 2 || responder.counts().skipped != 2 {
                return 1;
            }
            responder
                .reply(request.seq, &answer(&buf[..request.len]))
                .unwrap();
            i32::from(responder.recv_timeout(GUARD, &mut buf).is_ok())
        }
        // Takes one request and never answers it.
        "hang" => {
            responder.recv_timeout(GUARD, &mut buf).unwrap();
            say("took");
            hold();
            0
        }
        // Takes one request, then answers it after being superseded: refused.
        "zombie" => {
            let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
            say("took");
            hold();
            i32::from(responder.reply(request.seq, b"old") != Err(ReplyError::Superseded))
        }
        other => panic!("unknown child {other}"),
    }
}

// ---- the tests ----

fn round_trips_lockstep_and_pipelined() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut child = spawn_child(&requester, "echo");
    assert_eq!(child.line_from_child(), "ready");
    let mut reply = [0; 64];
    for i in 0u32..10_000 {
        let request = [i as u8, (i >> 8) as u8, 3];
        let seq = requester.send(&request).unwrap();
        let n = requester.recv_timeout(seq, GUARD, &mut reply).unwrap();
        assert_eq!(&reply[..n], answer(&request).as_slice(), "round {i}");
    }
    // Pipelined: send block k, collect block k - 3 with a deadline of "now" when it is there,
    // and wait for the rest at the end.
    let mut pending = std::collections::VecDeque::new();
    for i in 0u32..2_000 {
        let request = [i as u8, 9];
        pending.push_back((requester.send(&request).unwrap(), request));
        if pending.len() > 3 {
            let (seq, request) = pending.pop_front().unwrap();
            match requester.recv_timeout(seq, GUARD, &mut reply) {
                Ok(n) => assert_eq!(&reply[..n], answer(&request).as_slice()),
                Err(RecvReplyTimeoutError::Skipped) => {}
                Err(other) => panic!("{other:?}"),
            }
        }
    }
    assert_eq!(requester.counts().torn, 0);
    drop(requester);
    assert!(
        child.child.wait().unwrap().success(),
        "the child saw the requester go"
    );
}

fn a_late_reply_is_discarded_and_counted() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut child = spawn_child(&requester, "late");
    assert_eq!(child.line_from_child(), "ready");
    let mut buf = [0; 64];
    let slow = requester.send(b"slow").unwrap();
    assert_eq!(child.line_from_child(), "took");
    // The deadline is "now": the child holds the reply, so this one gives up.
    assert_eq!(
        requester.recv_deadline(slow, Instant::now(), &mut buf),
        Err(RecvReplyTimeoutError::Timeout)
    );
    child.line_to_child(); // it replies now, after the deadline
    let next = requester.send(b"next").unwrap();
    let n = requester.recv_timeout(next, GUARD, &mut buf).unwrap();
    assert_eq!(
        &buf[..n],
        b"ofyu",
        "the reply to the request asked for, not the late one"
    );
    assert_eq!(requester.counts().late, 1);
    drop(requester);
    assert!(child.child.wait().unwrap().success());
}

fn a_reply_past_the_asked_one_is_answered_at_once() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut child = spawn_child(&requester, "skipper");
    assert_eq!(child.line_from_child(), "ready");
    let first = requester.send(&[1]).unwrap();
    let second = requester.send(&[2]).unwrap();
    let third = requester.send(&[3]).unwrap();
    child.line_to_child();
    let mut buf = [0; 64];
    assert_eq!(requester.recv_timeout(third, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 4);
    // A minute of deadline, answered as "moved on" because the reply to a later request is in.
    assert_eq!(
        requester.recv_timeout(first, GUARD, &mut buf),
        Err(RecvReplyTimeoutError::Skipped)
    );
    assert_eq!(
        requester.recv_timeout(second, GUARD, &mut buf),
        Err(RecvReplyTimeoutError::Skipped)
    );
    drop(requester);
    assert!(
        child.child.wait().unwrap().success(),
        "the child skipped two and nothing more"
    );
}

fn a_killed_child_never_hangs_the_requester() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut child = spawn_child(&requester, "hang");
    let seq = requester.send(&[1]).unwrap();
    assert_eq!(child.line_from_child(), "took");
    child.child.kill().unwrap();
    child.child.wait().unwrap();
    let mut buf = [0; 64];
    // The wait ends at its deadline (a short one: the child is dead and nothing will answer).
    assert_eq!(
        requester.recv_timeout(seq, Duration::from_millis(50), &mut buf),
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
    // A killed process sets no flag: it is not "disconnected", it is silent.
    assert!(requester.counts().late == 0);
}

fn a_restart_supersedes_the_old_child_and_a_new_one_answers() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut old = spawn_child(&requester, "zombie");
    let first = requester.send(b"first").unwrap();
    assert_eq!(old.line_from_child(), "took");

    requester.restart();
    let mut new = spawn_child(&requester, "echo");
    assert_eq!(new.line_from_child(), "ready");
    let again = requester.send(b"again").unwrap();
    assert_eq!(again.get(), first.get(), "the numbers start again");
    let mut buf = [0; 64];
    let n = requester.recv_timeout(again, GUARD, &mut buf).unwrap();
    assert_eq!(&buf[..n], b"bhbjo", "answered by the new child");

    old.line_to_child(); // the old child answers now: refused as superseded
    assert!(old.child.wait().unwrap().success());
    // Its refused reply left nothing behind.
    let next = requester.send(b"x").unwrap();
    assert_eq!(requester.recv_timeout(next, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], b'y');
    assert_eq!(requester.counts().stale, 0);
    drop(requester);
    assert!(new.child.wait().unwrap().success());
}

fn a_child_of_another_layout_is_refused() {
    let requester = Requester::create(layout()).unwrap();
    let mut child = spawn_child(&requester, "wrong-layout");
    assert!(child.child.wait().unwrap().success());
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("child") {
        std::process::exit(child(&args));
    }
    guard(600);
    let tests: Vec<(&str, fn())> = vec![
        (
            "round_trips_lockstep_and_pipelined",
            round_trips_lockstep_and_pipelined,
        ),
        (
            "a_late_reply_is_discarded_and_counted",
            a_late_reply_is_discarded_and_counted,
        ),
        (
            "a_reply_past_the_asked_one_is_answered_at_once",
            a_reply_past_the_asked_one_is_answered_at_once,
        ),
        (
            "a_killed_child_never_hangs_the_requester",
            a_killed_child_never_hangs_the_requester,
        ),
        (
            "a_restart_supersedes_the_old_child_and_a_new_one_answers",
            a_restart_supersedes_the_old_child_and_a_new_one_answers,
        ),
        (
            "a_child_of_another_layout_is_refused",
            a_child_of_another_layout_is_refused,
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
