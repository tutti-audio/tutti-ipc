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
//! - `an_old_responder_cannot_answer_a_new_request`: a requester that compares only the sequence
//!   number of a stamp and not its epoch (the old responder's reply, stamped with the old epoch, is
//!   delivered as the answer to the new request with the same number); `restart` that does not
//!   reset the heads while the check on the head ignores the epoch.

use std::time::{Duration, Instant};

use loom::sync::Arc;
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
    fn wait(&self, _deadline: Instant) -> Wake {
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

/// The two ends over one set of words, with a notification channel each way.
fn ends() -> (
    Requester<Shared, ModelChannel, ModelChannel>,
    Responder<Shared, ModelChannel, ModelChannel>,
) {
    let mem = Shared::new();
    let (request, reply) = (ModelChannel::new(2), ModelChannel::new(2));
    let requester = Requester::new(mem.clone(), request.clone(), reply.clone(), SHAPE);
    let responder = Responder::new(mem, request, reply, SHAPE);
    (requester, responder)
}

/// The model's deadline: the model channel ignores it.
fn later() -> Instant {
    Instant::now() + Duration::from_secs(1)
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
        requester.restart();
        let thread = thread::spawn(move || {
            // Superseded if it notices the restart first; otherwise its reply is written with the
            // old epoch.
            let _ = old.reply(taken.seq, &[99; 16]);
        });
        let second = requester.send(&[2; 16]).unwrap();
        assert_eq!(second, first, "the new epoch numbers from 1 again");
        let mut out = [0; 16];
        // No responder of the new epoch exists: nothing may answer.
        assert_eq!(
            requester.recv_deadline(second, later(), &mut out),
            Err(Miss::NotYet)
        );
        thread.join().unwrap();
    });
}
