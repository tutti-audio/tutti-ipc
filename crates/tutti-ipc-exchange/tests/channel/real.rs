#[cfg(unix)]
use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use tutti_ipc_exchange::Handles;
use tutti_ipc_exchange::{
    Layout, OpenError, RecvReplyError, RecvReplyTimeoutError, ReplyError, Requester, Responder,
    SendError, ShareError, TryRecvReplyError, channel,
};

/// A wait that must end because of an event gets this long: a hang guard, never a measure.
const GUARD: Duration = Duration::from_secs(60);

fn layout() -> Layout {
    Layout::new(32, 32, 8).unwrap()
}

/// Ends the test binary if a wait with no deadline never does: a hang guard, never a measure.
fn hang_guard() {
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(600));
        eprintln!("hang guard: no test takes 600 s");
        std::process::exit(2);
    });
}

/// The reply to a request: every byte plus one.
fn answer(request: &[u8]) -> Vec<u8> {
    request.iter().map(|b| b.wrapping_add(1)).collect()
}

/// The two ends made each way there is: in one process, and as a parent and its child make them,
/// with the child's end opened here from owned handles.
fn pairs(layout: Layout) -> [(&'static str, Requester, Responder); 3] {
    let in_process = channel(layout).unwrap();
    let requester = Requester::create(layout).unwrap();
    let handles = requester.try_clone_to_owned().unwrap();
    let parent_asks = (requester, Responder::open_owned(handles, layout).unwrap());
    let responder = Responder::create(layout).unwrap();
    let handles = responder.try_clone_to_owned().unwrap();
    let child_asks = (Requester::open_owned(handles, layout).unwrap(), responder);
    [
        ("one process", in_process.0, in_process.1),
        ("the parent asks", parent_asks.0, parent_asks.1),
        ("the child asks", child_asks.0, child_asks.1),
    ]
}

#[test]
fn lockstep_round_trips_keep_every_byte_and_every_number() {
    for (pair, mut requester, mut responder) in pairs(layout()) {
        println!("{pair}");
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
}

#[test]
fn pipelined_replies_are_collected_by_number_in_any_order() {
    for (pair, mut requester, mut responder) in pairs(layout()) {
        println!("{pair}");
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
}

#[test]
fn a_reply_past_the_asked_one_is_answered_at_once() {
    for (pair, mut requester, mut responder) in pairs(layout()) {
        println!("{pair}");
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
}

#[test]
fn a_second_reply_to_a_request_is_refused_and_the_first_stays_whole() {
    for (pair, mut requester, mut responder) in pairs(layout()) {
        println!("{pair}");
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
}

#[test]
fn a_dropped_peer_ends_a_wait_in_progress() {
    let mut buf = [0; 32];
    for (pair, mut requester, responder) in pairs(layout()) {
        let seq = requester.send(&[1]).unwrap();
        let dropper = thread::spawn(move || drop(responder));
        assert_eq!(
            requester.recv_timeout(seq, GUARD, &mut buf),
            Err(RecvReplyTimeoutError::Disconnected),
            "{pair}"
        );
        dropper.join().unwrap();
    }
    for (pair, requester, mut responder) in pairs(layout()) {
        let dropper = thread::spawn(move || drop(requester));
        assert_eq!(
            responder.recv_timeout(GUARD, &mut buf),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "{pair}"
        );
        dropper.join().unwrap();
    }
}

#[test]
fn a_disconnect_from_another_thread_ends_a_wait_with_no_deadline() {
    hang_guard();
    let mut buf = [0; 32];
    for (pair, mut requester, mut responder) in pairs(layout()) {
        let seq = requester.send(&[1]).unwrap();
        let handle = requester.disconnect_handle();
        let stop = thread::spawn(move || handle.disconnect());
        assert_eq!(
            requester.recv(seq, &mut buf),
            Err(RecvReplyError::Disconnected),
            "{pair}"
        );
        assert_eq!(requester.send(&[2]), Err(SendError::Disconnected));
        stop.join().unwrap();

        let request = responder.recv(&mut buf).unwrap();
        let handle = responder.disconnect_handle();
        let stop = thread::spawn(move || handle.disconnect());
        assert_eq!(responder.recv(&mut buf), Err(mpsc::RecvError), "{pair}");
        assert_eq!(
            responder.reply(request.seq, &[1]),
            Err(ReplyError::Disconnected)
        );
        stop.join().unwrap();
    }
}

/// The mark that a requester has opened the exchange keeps a second one, which would number from
/// 1 again, from taking the first one's replies for its own.
#[test]
fn an_exchange_has_one_requester_in_its_life() {
    let mut responder = Responder::create(layout()).unwrap();
    let owned = || responder.try_clone_to_owned().unwrap();
    let (first, second) = (owned(), owned());
    let mut requester = Requester::open_owned(first, layout()).unwrap();
    let seq = requester.send(&[1]).unwrap();
    let mut buf = [0; 32];
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    responder.reply(request.seq, &[2]).unwrap();
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
    drop(requester);
    assert!(matches!(
        Requester::open_owned(second, layout()),
        Err(OpenError::Opened)
    ));
}

/// Each side's exchange is opened by the other side's end only.
#[test]
fn an_exchange_is_opened_only_by_the_end_it_was_made_for() {
    let requester = Requester::create(layout()).unwrap();
    let responder = Responder::create(layout()).unwrap();
    for refused in [
        Requester::open_owned(requester.try_clone_to_owned().unwrap(), layout()).map(drop),
        Responder::open_owned(responder.try_clone_to_owned().unwrap(), layout()).map(drop),
    ] {
        assert!(
            matches!(
                refused,
                Err(OpenError::Region(tutti_ipc_shm::OpenError::BadMagic))
            ),
            "{refused:?}"
        );
    }
}

/// A requester a child opened has no replacement of its responder to start an epoch for: a
/// restart there leaves the exchange as it was.
#[test]
fn a_restart_of_a_childs_requester_does_nothing() {
    let [_, _, (_, mut requester, mut responder)] = pairs(layout());
    let seq = requester.send(&[1]).unwrap();
    requester.restart();
    requester.restart_reclaiming();
    let mut buf = [0; 32];
    let request = responder.recv_timeout(GUARD, &mut buf).unwrap();
    assert_eq!(request.seq, seq);
    responder.reply(request.seq, &[2]).unwrap();
    assert_eq!(requester.recv_timeout(seq, GUARD, &mut buf), Ok(1));
    assert_eq!(requester.send(&[3]).unwrap().get(), seq.get() + 1);
}

#[test]
fn an_end_with_no_child_end_cannot_be_shared() {
    let [in_process, parent_asks, child_asks] = pairs(layout());
    let mut command = std::process::Command::new("unused");
    for refused in [
        in_process.1.try_clone_to_owned().map(drop),
        in_process.2.try_clone_to_owned().map(drop),
        in_process.1.share_with(&mut command).map(drop),
        in_process.2.share_with(&mut command).map(drop),
        parent_asks.2.try_clone_to_owned().map(drop),
        parent_asks.2.share_with(&mut command).map(drop),
        child_asks.1.try_clone_to_owned().map(drop),
        child_asks.1.share_with(&mut command).map(drop),
    ] {
        assert!(matches!(refused, Err(ShareError::NotShareable)), "{refused:?}");
    }
}

#[test]
fn a_deadline_of_now_never_waits_and_a_past_one_the_same() {
    for (pair, mut requester, mut responder) in pairs(layout()) {
        println!("{pair}");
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
