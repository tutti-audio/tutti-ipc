//! Loom models of the request and reply protocol, run with `--cfg loom` (CI's environment sets it)
//! over the shipped `core` code with loom's atomics as the memory.
//!
//! A notification channel is modelled by a flag with `Relaxed` accesses that answers "notified" spuriously a few
//! times and then "timed out": the real notification protocol is modelled in
//! `tutti-ipc-notify`, and a model channel that synchronised would hide a missing ordering here.
//! Only the words and fences of the protocol carry data between the two threads. Payloads are 16
//! bytes (two words) of one repeated byte, so a copy that mixes two writes is visible.
//!
//! What each model catches, by the change that makes it fail:
//!
//! - `a_request_is_answered_whole_and_in_kind`: `Release` weakened to `Relaxed` in
//!   `seqlock::write_end` (a stamp seen before its payload: the buffer is stale); `Release`
//!   weakened to `Relaxed` in the stores of `RequestHead` and `ReplyHead`, or `Acquire` weakened to
//!   `Relaxed` in their loads (a head seen before the slot it names: the requester answers
//!   `Skipped` for a reply that was made, which the model forbids for a single request); `Acquire`
//!   weakened in `seqlock::read_begin`.
//! - `a_lapped_slot_is_never_delivered_torn`: the `Release` fence of `seqlock::write_begin` or the
//!   `Acquire` fence of `seqlock::read_retry` removed or weakened (a copy that mixes the old and
//!   the new request or reply passes the check: the payload is not one repeated byte, or is not
//!   the answer to the asked number); `read_retry` removed from the requester's `poll` or the
//!   responder's `poll`.
//! - `an_old_responder_cannot_answer_a_new_request`: the old responder runs while the restart
//!   happens, so two orders of its stores against the restart's are explored. (a) Its reply lands
//!   whole before the restart: the slot holds the old epoch's stamp for number 1 when the new
//!   epoch asks for number 1. A requester that compares only the sequence number of a stamp
//!   (`found == want` weakened to a sequence-only compare) delivers `[99; 16]`, and the model's
//!   `Err(NotYet)` fails. (b) Its head store lands after the restart reset the heads, so the head
//!   word holds the old epoch's stamp for number 1: with `same_epoch` always true, `seq_in` reads
//!   it as the new epoch's reply to number 1 and `poll` answers `Skipped`, and `Err(NotYet)` fails;
//!   so does a `restart` that leaves the heads alone while the head check ignores the epoch. With
//!   the epoch kept, the head is read as no reply of this epoch and the answer is `NotYet`.
//! - `a_restart_between_the_check_and_the_write_never_tears_a_reply`: two writers in one reply
//!   slot. Whether a slot has one writer is decided by one thing: the compare-exchange from the
//!   stamp read before writing to the busy mark (`seqlock::write_claim`) succeeds for one of two
//!   racing claimants, because both act on the same word, and nothing but its claimant ever takes
//!   the mark off (`write_end`, or `write_release` before any data store). `restart` leaves every
//!   claim alone.
//!   Why the fixed protocol passes: take the interleaving where the old responder passed its
//!   epoch check and claims, then the restart runs and the new responder replies. The new claim
//!   reads the busy mark (or its compare-exchange fails on it) and returns `Busy` before storing
//!   a word; the old responder's words and its `write_end` carry the old epoch's stamp, which the
//!   requester does not accept for the new epoch's number, so the model sees `NotYet`. Take the
//!   interleaving where the new reply publishes first: the old claim, which reads the new stamp as
//!   the word it expects, succeeds, finds the epoch changed and gives the slot back unwritten
//!   (`write_release`), and the model sees the new reply, `[77; 16]`, or `Skipped` while the mark
//!   was up. In neither is a word of the slot stored by both.
//!   Why dropping the claim, or letting `restart` clear a busy mark, fails: with no claim the old
//!   and the new reply store their words in any order, and `[99, 77]` under the new stamp is
//!   delivered; with the mark cleared by `restart` (the first version of this protocol, which CI's
//!   run of this model rejected) the old responder claims, the restart clears its mark, the new
//!   responder claims and stores `[77; 16]`, the old one stores `[99; 16]` over it and publishes
//!   the old stamp, and the new responder publishes the new stamp over the old one's words:
//!   `try_recv` delivers `[99; 16]` as the answer to the new request, which the model's
//!   `[77; 16]` check rejects. Removing the epoch from the stamp compare instead is caught by the
//!   model above.
//! - `an_old_responder_cannot_move_the_reply_head_of_a_new_epoch`: the old responder's reply runs
//!   against a restart and the new responder's reply, to a later request. A head moved by a load
//!   and a store, or by a compare-exchange that does not look at the epoch again after loading the
//!   head, can put the old epoch's stamp over the new one: the passed-over request then answers
//!   `NotYet` where the model wants `Skipped`.
//! - `a_disconnect_ends_a_wait_that_is_just_beginning`: the disconnect runs while the requester is
//!   anywhere between its first look and its sleep. Its reply channel is `Level`, which sleeps until
//!   notified and publishes what came before the notification, as the real one does, so a lost
//!   wake is a deadlock: `disconnect` without its `notify`, or with the `notify` before the flag
//!   is raised.
//! - `a_disconnect_ends_a_responders_wait_that_is_just_beginning`: the same for the responder, with
//!   no deadline: its `disconnect` without the `notify`, or with the `notify` before the flag.
//! - `a_dropped_requester_ends_a_wait_after_its_last_request_is_taken` and
//!   `a_dropped_responder_ends_a_wait_with_no_deadline`: a drop without its `notify` (the wait with
//!   no deadline never ends), or `poll` reading the "gone" word after the head and the slot (the
//!   request, or the reply, made just before the drop is lost to "gone").
//! - `a_reply_seen_by_the_disconnecting_thread_is_not_lost`: `Release` weakened to `Relaxed` in
//!   `disconnect`'s `fetch_max`, or `Acquire` to `Relaxed` in the flag's load (the flag seen before
//!   the reply made ahead of it: `Disconnected` for a request that was answered).
//!
//! The models run with `LOOM_MAX_PREEMPTIONS=3` (CI sets it); the unbounded search is far longer.

use std::time::{Duration, Instant};

use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;

use crate::core::{Idle, Miss, Requester, Responder};
use crate::layout::Shape;
use crate::mem::{Cell, Listen, Mem, Notify, Part, Wake};
use crate::sync::{AtomicU64, Ordering};

const DEPTH: usize = 2;
const SHAPE: Shape = Shape {
    request_len: 16,
    reply_len: 16,
    depth: DEPTH,
};

/// The header words and four per slot, then two payload words per half slot.
struct Words {
    cells: Vec<AtomicU64>,
    payload: Vec<AtomicU64>,
}

#[derive(Clone)]
struct Shared(Arc<Words>);

impl Shared {
    fn new() -> Shared {
        Shared(Arc::new(Words {
            cells: (0..5 + 4 * DEPTH).map(|_| AtomicU64::new(0)).collect(),
            payload: (0..4 * DEPTH).map(|_| AtomicU64::new(0)).collect(),
        }))
    }

    fn first_word(part: Part) -> usize {
        match part {
            Part::Request(slot) => slot * 4,
            Part::Reply(slot) => slot * 4 + 2,
        }
    }
}

impl Mem for Shared {
    fn cell(&self, cell: Cell) -> &AtomicU64 {
        let index = match cell {
            Cell::Epoch => 0,
            Cell::RequestHead => 1,
            Cell::ReplyHead => 2,
            Cell::RequesterGone => 3,
            Cell::ResponderGone => 4,
            Cell::RequestStamp(slot) => 5 + slot * 4,
            Cell::RequestLen(slot) => 5 + slot * 4 + 1,
            Cell::ReplyStamp(slot) => 5 + slot * 4 + 2,
            Cell::ReplyLen(slot) => 5 + slot * 4 + 3,
        };
        &self.0.cells[index]
    }

    fn read(&self, part: Part, buf: &mut [u8]) {
        let first = Shared::first_word(part);
        for (i, chunk) in buf.chunks_mut(8).enumerate() {
            let word = self.0.payload[first + i]
                .load(Ordering::Relaxed)
                .to_le_bytes();
            chunk.copy_from_slice(&word[..chunk.len()]);
        }
    }

    fn write(&self, part: Part, data: &[u8]) {
        let first = Shared::first_word(part);
        for (i, chunk) in data.chunks(8).enumerate() {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.0.payload[first + i].store(u64::from_le_bytes(word), Ordering::Relaxed);
        }
    }
}

struct ChannelState {
    notified: AtomicU64,
    /// Spurious "notified" answers left before the wait times out.
    spurious: AtomicU64,
}

/// Both ends of one model channel: a clone shares the state.
#[derive(Clone)]
struct ModelChannel(Arc<ChannelState>);

impl ModelChannel {
    fn new(spurious: u64) -> ModelChannel {
        ModelChannel(Arc::new(ChannelState {
            notified: AtomicU64::new(0),
            spurious: AtomicU64::new(spurious),
        }))
    }
}

impl Notify for ModelChannel {
    fn notify(&self) {
        self.0.notified.store(1, Ordering::Relaxed);
    }
}

impl Listen for ModelChannel {
    fn wait(&mut self, _deadline: Option<Instant>) -> Wake {
        if self.0.notified.swap(0, Ordering::Relaxed) == 1 {
            return Wake::Notified;
        }
        thread::yield_now();
        let left = self.0.spurious.load(Ordering::Relaxed);
        if left == 0 {
            return Wake::TimedOut;
        }
        self.0.spurious.store(left - 1, Ordering::Relaxed);
        Wake::Notified
    }
}

/// The words and the two notification channels the ends share.
fn parts() -> (Shared, ModelChannel, ModelChannel) {
    (Shared::new(), ModelChannel::new(2), ModelChannel::new(2))
}

type ModelRequester = Requester<Shared, ModelChannel, ModelChannel>;
type ModelResponder = Responder<Shared, ModelChannel, ModelChannel>;

/// The two ends over one set of words, with a notification channel each way.
fn ends() -> (ModelRequester, ModelResponder) {
    let (mem, request, reply) = parts();
    let requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
    let responder = Responder::new(mem, request, reply, SHAPE);
    (requester, responder)
}

/// The model's deadline: the model channel ignores it.
fn later() -> Option<Instant> {
    Some(Instant::now() + Duration::from_secs(1))
}

#[test]
fn a_request_is_answered_whole_and_in_kind() {
    loom::model(|| {
        let (mut requester, mut responder) = ends();
        let thread = thread::spawn(move || {
            let mut buf = [0; 16];
            if let Ok(request) = responder.recv_deadline(later(), &mut buf) {
                assert_eq!(buf, [1; 16], "the request as it was sent");
                responder.reply(request.seq, &[11; 16]).unwrap();
            }
        });
        let seq = requester.send(&[1; 16]).unwrap();
        let mut out = [0; 16];
        // One request, nothing later to make the responder move past it: it is answered or the
        // time runs out, and an answer is the whole reply to this request.
        match requester.recv_deadline(seq, later(), &mut out) {
            Ok(n) => assert_eq!((n, out), (16, [11; 16])),
            Err(miss) => assert_eq!(miss, Miss::NotYet),
        }
        thread.join().unwrap();
    });
}

#[test]
fn a_lapped_slot_is_never_delivered_torn() {
    loom::model(|| {
        let (mut requester, mut responder) = ends();
        let thread = thread::spawn(move || {
            let mut buf = [0; 16];
            for _ in 0..3 {
                match responder.recv_deadline(later(), &mut buf) {
                    Ok(request) => {
                        let tag = request.seq.get() as u8;
                        assert_eq!(buf, [tag; 16], "request {} whole", request.seq);
                        let _ = responder.reply(request.seq, &[10 + tag; 16]);
                    }
                    Err(Idle::NotYet) => {}
                    Err(Idle::Disconnected) => break,
                }
            }
        });
        // Three requests into two slots: the third overwrites the first while the responder may
        // be reading it.
        let first = requester.send(&[1; 16]).unwrap();
        requester.send(&[2; 16]).unwrap();
        requester.send(&[3; 16]).unwrap();
        let mut out = [0; 16];
        match requester.recv_deadline(first, later(), &mut out) {
            Ok(n) => assert_eq!((n, out), (16, [11; 16]), "the reply to request 1, whole"),
            Err(miss) => assert!(matches!(miss, Miss::NotYet | Miss::Skipped), "{miss:?}"),
        }
        thread.join().unwrap();
    });
}

#[test]
fn an_old_responder_cannot_answer_a_new_request() {
    loom::model(|| {
        let (mut requester, mut old) = ends();
        let first = requester.send(&[1; 16]).unwrap();
        let mut buf = [0; 16];
        let taken = old.try_recv(&mut buf).unwrap();
        assert_eq!(taken.seq, first);
        // The old responder is running before the restart, so its reply can pass its epoch check
        // and then land anywhere among the restart's stores.
        let thread = thread::spawn(move || {
            let _ = old.reply(taken.seq, &[99; 16]);
        });
        requester.restart();
        let second = requester.send(&[2; 16]).unwrap();
        assert_eq!(
            second.get(),
            first.get(),
            "the new epoch numbers from 1 again"
        );
        let mut out = [0; 16];
        // No responder of the new epoch exists: nothing may answer.
        assert_eq!(
            requester.recv_deadline(second, later(), &mut out),
            Err(Miss::NotYet)
        );
        thread.join().unwrap();
    });
}

#[test]
fn a_restart_between_the_check_and_the_write_never_tears_a_reply() {
    loom::model(|| {
        let (mem, request, reply) = parts();
        let mut requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let mut old = Responder::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let first = requester.send(&[1; 16]).unwrap();
        let mut buf = [0; 16];
        let taken = old.try_recv(&mut buf).unwrap();
        assert_eq!(taken.seq, first);
        // The old responder's reply starts before the restart (it passes the epoch check) and
        // finishes after the new responder has begun its own reply to the same number.
        let thread = thread::spawn(move || {
            let _ = old.reply(taken.seq, &[99; 16]);
        });
        requester.restart();
        let mut new = Responder::new(mem, request, reply, SHAPE);
        let second = requester.send(&[2; 16]).unwrap();
        assert_eq!(second.get(), first.get());
        let taken = new.try_recv(&mut buf).unwrap();
        // The claim may refuse this reply (the old responder holds the slot): that is a lost
        // reply, never a torn one.
        let _ = new.reply(taken.seq, &[77; 16]);
        thread.join().unwrap();
        let mut out = [0; 16];
        match requester.try_recv(second, &mut out) {
            Ok(n) => assert_eq!((n, out), (16, [77; 16]), "the new responder's reply, whole"),
            Err(miss) => assert!(matches!(miss, Miss::NotYet | Miss::Skipped), "{miss:?}"),
        }
    });
}

#[test]
fn an_old_responder_cannot_move_the_reply_head_of_a_new_epoch() {
    loom::model(|| {
        let (mem, request, reply) = parts();
        let mut requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let mut old = Responder::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let first = requester.send(&[1; 16]).unwrap();
        let mut buf = [0; 16];
        let taken = old.try_recv(&mut buf).unwrap();
        assert_eq!(taken.seq, first);
        let thread = thread::spawn(move || {
            let _ = old.reply(taken.seq, &[99; 16]);
        });
        requester.restart();
        let mut new = Responder::new(mem, request, reply, SHAPE);
        let passed_over = requester.send(&[2; 16]).unwrap();
        // A slot the old responder does not touch, so this reply is always made.
        requester.send(&[3; 16]).unwrap();
        let taken = new.try_recv(&mut buf).unwrap();
        new.reply(taken.seq, &[77; 16]).unwrap();
        thread.join().unwrap();
        let mut out = [0; 16];
        assert_eq!(
            requester.try_recv(passed_over, &mut out),
            Err(Miss::Skipped)
        );
    });
}

/// A notification level that really sleeps: what `tutti-ipc-notify` promises its users, and no
/// more (the lock orders what came before a notification with the wait that consumes it).
#[derive(Clone)]
struct Level(Arc<(Mutex<bool>, Condvar)>);

impl Level {
    fn new() -> Level {
        Level(Arc::new((Mutex::new(false), Condvar::new())))
    }
}

impl Notify for Level {
    fn notify(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_one();
    }
}

impl Listen for Level {
    fn wait(&mut self, _deadline: Option<Instant>) -> Wake {
        let mut notified = self.0.0.lock().unwrap();
        while !*notified {
            notified = self.0.1.wait(notified).unwrap();
        }
        *notified = false;
        Wake::Notified
    }
}

#[test]
fn a_disconnect_ends_a_wait_that_is_just_beginning() {
    loom::model(|| {
        let (mem, request, reply) = (Shared::new(), Level::new(), Level::new());
        let mut requester = Requester::new(mem, request, reply.clone(), SHAPE);
        let seq = requester.send(&[1; 16]).unwrap();
        let handle = requester.disconnect_handle(reply);
        let thread = thread::spawn(move || handle.disconnect());
        let mut out = [0; 16];
        // Nothing answers and there is no deadline: only the disconnect ends this.
        assert_eq!(
            requester.recv_deadline(seq, None, &mut out),
            Err(Miss::Disconnected)
        );
        thread.join().unwrap();
    });
}

#[test]
fn a_disconnect_ends_a_responders_wait_that_is_just_beginning() {
    loom::model(|| {
        let (mem, request, reply) = (Shared::new(), Level::new(), Level::new());
        let mut responder = Responder::new(mem, request.clone(), reply, SHAPE);
        let handle = responder.disconnect_handle(request);
        let thread = thread::spawn(move || handle.disconnect());
        let mut out = [0; 16];
        // Nothing asks and there is no deadline: only the disconnect ends this.
        assert_eq!(
            responder.recv_deadline(None, &mut out),
            Err(Idle::Disconnected)
        );
        thread.join().unwrap();
    });
}

#[test]
fn a_dropped_requester_ends_a_wait_after_its_last_request_is_taken() {
    loom::model(|| {
        let (mem, request, reply) = (Shared::new(), Level::new(), Level::new());
        let mut requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let mut responder = Responder::new(mem, request, reply, SHAPE);
        let thread = thread::spawn(move || {
            requester.send(&[1; 16]).unwrap();
        });
        let mut buf = [0; 16];
        let taken = responder
            .recv_deadline(None, &mut buf)
            .expect("the request sent before the drop");
        assert_eq!((taken.len, buf), (16, [1; 16]));
        assert_eq!(
            responder.recv_deadline(None, &mut buf),
            Err(Idle::Disconnected)
        );
        thread.join().unwrap();
    });
}

#[test]
fn a_dropped_responder_ends_a_wait_with_no_deadline() {
    loom::model(|| {
        let (mem, request, reply) = (Shared::new(), Level::new(), Level::new());
        let mut requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
        let mut responder = Responder::new(mem, request, reply, SHAPE);
        let seq = requester.send(&[1; 16]).unwrap();
        let thread = thread::spawn(move || {
            let mut buf = [0; 16];
            let taken = responder.try_recv(&mut buf).unwrap();
            // Dropped as the closure ends.
            responder.reply(taken.seq, &[11; 16]).unwrap();
        });
        let mut out = [0; 16];
        // The reply made before the drop is the answer, never "gone".
        assert_eq!(requester.recv_deadline(seq, None, &mut out), Ok(16));
        assert_eq!(out, [11; 16]);
        if let Ok(next) = requester.send(&[2; 16]) {
            assert_eq!(
                requester.recv_deadline(next, None, &mut out),
                Err(Miss::Disconnected)
            );
        }
        thread.join().unwrap();
    });
}

#[test]
fn a_reply_seen_by_the_disconnecting_thread_is_not_lost() {
    loom::model(|| {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[1; 16]).unwrap();
        let mut buf = [0; 16];
        let taken = responder.try_recv(&mut buf).unwrap();
        let handle = requester.disconnect_handle(ModelChannel::new(0));
        // One thread stands for the responder's last reply and then its exit being seen.
        let thread = thread::spawn(move || {
            responder.reply(taken.seq, &[11; 16]).unwrap();
            handle.disconnect();
            // A killed responder says nothing: it is not dropped until the requester has looked.
            responder
        });
        let mut out = [0; 16];
        match requester.try_recv(seq, &mut out) {
            Ok(n) => assert_eq!((n, out), (16, [11; 16])),
            Err(miss) => assert_eq!(miss, Miss::NotYet),
        }
        drop(thread.join().unwrap());
    });
}
