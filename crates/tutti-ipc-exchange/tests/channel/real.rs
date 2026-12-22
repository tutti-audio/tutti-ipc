#[cfg(unix)]
use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use tutti_ipc_exchange::Handles;
use tutti_ipc_exchange::{
    Layout, OpenError, RecvReplyTimeoutError, ReplyError, Requester, Responder, ShareError,
    TryRecvReplyError, channel,
};

/// A wait that must end because of an event gets this long: a hang guard, never a measure.
const GUARD: Duration = Duration::from_secs(60);

fn layout() -> Layout {
    Layout::new(32, 32, 8).unwrap()
}

/// The reply to a request: every byte plus one.
fn answer(request: &[u8]) -> Vec<u8> {
    request.iter().map(|b| b.wrapping_add(1)).collect()
}

#[test]
fn lockstep_round_trips_keep_every_byte_and_every_number() {
    let (mut requester, mut responder) = channel(layout()).unwrap();
    let server = thread::spawn(move || {
        let mut buf = [0; 32];
        let mut served = 0u32;
        loop {
            match responder.recv_timeout(GUARD, &mut buf) {
                Ok(request) => {
                    assert_eq!(request.skipped, 0, "lockstep leaves nothing to skip");
                    responder
                        .reply(request.seq, &answer(&buf[..request.len]))
                        .unwrap();
                    served += 1;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return served,
                Err(other) => panic!("{other:?}"),
            }
        }
    });
    let mut reply = [0; 32];
    for i in 0u32..100_000 {
        let len = (i % 33) as usize;
        let request: Vec<u8> = (0..len).map(|j| (i as usize + j) as u8).collect();
        let seq = requester.send(&request).unwrap();
        assert_eq!(seq.get(), i + 1);
        let n = requester.recv_timeout(seq, GUARD, &mut reply).unwrap();
        assert_eq!(&reply[..n], answer(&request).as_slice(), "round {i}");
    }
    assert_eq!(requester.counts(), Default::default());
    drop(requester);
    assert_eq!(server.join().unwrap(), 100_000);
}

#[test]
fn pipelined_replies_are_collected_by_number_in_any_order() {
    let (mut requester, mut responder) = channel(layout()).unwrap();
    let server = thread::spawn(move || {
        let mut buf = [0; 32];
        // Serves every request it takes, newest first when several are waiting.
        while let Ok(request) = responder.recv_timeout(GUARD, &mut buf) {
            responder
                .reply(request.seq, &answer(&buf[..request.len]))
                .unwrap();
        }
    });
    let mut reply = [0; 32];
    for round in 0u8..200 {
        let mut asked = Vec::new();
        for i in 0..4u8 {
            let request = [round, i, 7];
            asked.push((requester.send(&request).unwrap(), request));
        }
        for (seq, request) in asked.into_iter().rev() {
            match requester.recv_timeout(seq, GUARD, &mut reply) {
                Ok(n) => assert_eq!(&reply[..n], answer(&request).as_slice()),
                // The responder took a newer request first and passed this one over.
                Err(RecvReplyTimeoutError::Skipped) => {}
                Err(other) => panic!("{other:?}"),
            }
        }
    }
    drop(requester);
    server.join().unwrap();
}

#[test]
fn a_reply_past_the_asked_one_is_answered_at_once() {
    let (mut requester, mut responder) = channel(layout()).unwrap();
    let (go, wait_for_go) = mpsc::channel::<()>();
    let server = thread::spawn(move || {
        wait_for_go.recv().unwrap();
        let mut buf = [0; 32];
        let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
        assert_eq!(request.skipped, 2);
        responder.reply(request.seq, &[42]).unwrap();
        assert_eq!(responder.counts().skipped, 2);
        responder
    });
    let first = requester.send(&[1]).unwrap();
    let second = requester.send(&[2]).unwrap();
    let third = requester.send(&[3]).unwrap();
    go.send(()).unwrap();
    let mut buf = [0; 32];
    assert_eq!(requester.recv_timeout(third, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 42);
    // The deadline is a minute away; the answer is "the responder moved on".
    assert_eq!(
        requester.recv_timeout(first, GUARD, &mut buf),
        Err(RecvReplyTimeoutError::Skipped)
    );
    assert_eq!(
        requester.try_recv(second, &mut buf),
        Err(TryRecvReplyError::Skipped)
    );
    drop(server.join().unwrap());
}

#[test]
fn a_second_reply_to_a_request_is_refused_and_the_first_stays_whole() {
    let (mut requester, mut responder) = channel(layout()).unwrap();
    let seq = requester.send(b"ping").unwrap();
    let mut buf = [0; 32];
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    responder.reply(request.seq, b"first!").unwrap();
    assert_eq!(
        responder.reply(request.seq, b"second"),
        Err(ReplyError::AlreadyReplied)
    );
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(6));
    assert_eq!(&buf[..6], b"first!");
}

#[test]
fn a_dropped_peer_ends_a_wait_in_progress() {
    let (mut requester, responder) = channel(layout()).unwrap();
    let seq = requester.send(&[1]).unwrap();
    let dropper = thread::spawn(move || drop(responder));
    let mut buf = [0; 32];
    assert_eq!(
        requester.recv_timeout(seq, GUARD, &mut buf),
        Err(RecvReplyTimeoutError::Disconnected)
    );
    dropper.join().unwrap();

    let (requester, mut responder) = channel(layout()).unwrap();
    let dropper = thread::spawn(move || drop(requester));
    assert_eq!(
        responder.recv_timeout(GUARD, &mut buf),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    dropper.join().unwrap();
}

#[test]
fn a_deadline_of_now_never_waits_and_a_past_one_the_same() {
    let (mut requester, mut responder) = channel(layout()).unwrap();
    let seq = requester.send(&[1]).unwrap();
    let mut buf = [0; 32];
    assert_eq!(requester.try_recv(seq, &mut buf), Err(TryRecvReplyError::Empty));
    assert_eq!(
        requester.recv_deadline(seq, Instant::now(), &mut buf),
        Err(RecvReplyTimeoutError::Timeout)
    );
    assert_eq!(
        requester.recv_timeout(seq, Duration::ZERO, &mut buf),
        Err(RecvReplyTimeoutError::Timeout)
    );
    assert_eq!(responder.try_recv(&mut buf).map(|r| r.seq), Ok(seq));
    assert_eq!(
        responder.try_recv(&mut buf).map(|r| r.seq),
        Err(mpsc::TryRecvError::Empty)
    );
    assert_eq!(
        responder
            .recv_deadline(Instant::now(), &mut buf)
            .map(|r| r.seq),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
}

/// Unix: a descriptor number inherited by a child is the same number here, so the handles for a
/// child that has already exited open the exchange in this process too.
#[cfg(unix)]
fn handles_of(requester: &Requester) -> Handles {
    let mut command = Command::new("true");
    let share = requester.share_with(&mut command).unwrap();
    let mut child = command.spawn().unwrap();
    let handles = share.handles(&child).unwrap();
    child.wait().unwrap();
    handles
}

#[cfg(unix)]
fn open_in_this_process(requester: &Requester, layout: Layout) -> Result<Responder, OpenError> {
    let text = handles_of(requester).to_string();
    Responder::open(text.parse::<Handles>().unwrap(), layout)
}

#[cfg(unix)]
#[test]
fn a_responder_opens_what_the_requester_shared_and_refuses_another_layout() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut responder = open_in_this_process(&requester, layout()).unwrap();
    let seq = requester.send(b"ping").unwrap();
    let mut buf = [0; 32];
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    assert_eq!(&buf[..request.len], b"ping");
    responder.reply(request.seq, b"pong").unwrap();
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(4));
    assert_eq!(&buf[..4], b"pong");

    for other in [
        Layout::new(32, 32, 16).unwrap(),
        Layout::new(33, 32, 8).unwrap(),
        Layout::new(32, 64, 8).unwrap(),
    ] {
        let refused = open_in_this_process(&requester, other).unwrap_err();
        assert!(
            matches!(
                refused,
                OpenError::Region(tutti_ipc_shm::OpenError::Layout { .. })
            ),
            "{refused:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn a_restart_supersedes_the_old_responder_and_the_new_one_starts_at_one() {
    let mut requester = Requester::create(layout()).unwrap();
    let mut old = open_in_this_process(&requester, layout()).unwrap();
    let first = requester.send(&[1]).unwrap();
    let mut buf = [0; 32];
    let taken = old.recv_timeout(GUARD, &mut buf).unwrap();
    assert_eq!(taken.seq, first);

    requester.restart();
    let mut new = open_in_this_process(&requester, layout()).unwrap();
    assert_eq!(old.reply(taken.seq, &[99]), Err(ReplyError::Superseded));
    assert_eq!(
        old.try_recv(&mut buf).map(|r| r.seq),
        Err(mpsc::TryRecvError::Disconnected)
    );

    let again = requester.send(&[2]).unwrap();
    assert_eq!(again.get(), 1, "numbers start at 1 in the new epoch");
    let taken = new.recv_timeout(GUARD, &mut buf).unwrap();
    assert_eq!((taken.seq, buf[0]), (again, 2));
    new.reply(taken.seq, &[55]).unwrap();
    assert_eq!(requester.recv_timeout(again, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 55);
    // The old responder going away now does not disconnect the new one's requester.
    drop(old);
    let third = requester.send(&[3]).unwrap();
    assert!(requester.try_recv(third, &mut buf).is_err());
}

#[cfg(unix)]
#[test]
fn handles_read_back_from_their_text() {
    let requester = Requester::create(layout()).unwrap();
    let handles = handles_of(&requester);
    let text = handles.to_string();
    assert_eq!(text.split(':').count(), 3);
    assert_eq!(text.parse::<Handles>().unwrap().to_string(), text);
    assert_eq!(text.parse::<Handles>().unwrap(), handles);
    assert!("1:2".parse::<Handles>().is_err());
    assert!("1:2:3:4".parse::<Handles>().is_err());
    assert!("1:x:3".parse::<Handles>().is_err());
}

#[test]
fn an_exchange_opens_from_owned_handles_only_whole_and_of_its_layout() {
    let layout = Layout::new(8, 8, 2).unwrap();
    let mut requester = Requester::create(layout).unwrap();
    let owned = || requester.try_clone_to_owned().unwrap();
    assert!(matches!(
        Responder::open_owned(Vec::new(), layout),
        Err(OpenError::Handles { found: 0 })
    ));
    let mut two = owned();
    two.extend(owned());
    two.truncate(2);
    assert!(matches!(
        Responder::open_owned(two, layout),
        Err(OpenError::Handles { found: 2 })
    ));
    assert!(matches!(
        Responder::open_owned(owned(), Layout::new(8, 8, 4).unwrap()),
        Err(OpenError::Region(tutti_ipc_shm::OpenError::Layout { .. }))
    ));
    let mut responder = Responder::open_owned(owned(), layout).unwrap();
    let seq = requester.send(&[5]).unwrap();
    let mut buf = [0; 8];
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    responder.reply(request.seq, &[6]).unwrap();
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
    assert_eq!(buf[0], 6);

    let (in_process, _responder) = channel(layout).unwrap();
    assert!(matches!(
        in_process.try_clone_to_owned(),
        Err(ShareError::NotShareable)
    ));
}
