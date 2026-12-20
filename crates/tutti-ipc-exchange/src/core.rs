//! The request and reply protocol, over any [`Mem`] and [`Notify`] and [`Listen`]: the shipped code runs over a
//! region and notification channels, the loom models over loom's atomics.
//!
//! One requester and one responder share a ring of `depth` slots. A request with sequence number
//! `seq` goes in slot `seq % depth` and its reply in the same slot's reply half; each half is a
//! sequence lock (`seqlock`) whose word holds a stamp of the epoch and the number.
//!
//! - **Request:** the requester writes the slot, publishes its stamp, stores the stamp in
//!   `RequestHead` (release) and notifies the responder.
//! - **Take:** the responder reads `RequestHead`, copies that slot and checks its stamp after the
//!   copy. It takes the newest request and passes over older ones (counted): a request nobody has
//!   answered by the time a newer one arrives is not worth answering.
//! - **Reply:** the responder writes the reply half of the same slot, publishes its stamp, moves
//!   `ReplyHead` forward (release) and notifies the requester.
//! - **Collect:** the requester reads `ReplyHead` first, then the slot. A stamp equal to the one it
//!   asked for, still equal after the copy, is the reply. Otherwise, if the head is at or past the
//!   request, the responder moved on or the ring went round: the reply will not come
//!   ([`Miss::Skipped`]), answered at once. Otherwise it waits on its listener for the deadline.
//! - **Late:** a reply stamped with another number is never delivered. A request whose wait timed
//!   out is remembered, and when the head later passes it the reply (or its absence) is counted.
//! - **Epoch:** a restart bumps the epoch and resets the numbers. Stamps carry the epoch, so an old
//!   responder's reply to a number the new epoch has reused is not mistaken for the new one's.
//!
//! Every loop is bounded by the ring's depth, fixed when the exchange is built.

use std::time::Instant;

use crate::error::{ReplyError, SendError};
use crate::layout::Shape;
use crate::mem::{Cell, Listen, Mem, Notify, Part, Wake};
use crate::seqlock::{self, Read};
use crate::stamp::{gone, is_after, next_epoch, parts, same_epoch, seq_in, stamp};
use crate::sync::Ordering;
use crate::types::{Request, RequesterCounters, ResponderCounters, Seq};

/// Why the requester has no reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Miss {
    /// Not yet (or, after a deadline, not in time).
    NotYet,
    /// The responder moved on: it will not come.
    Skipped,
    /// The responder is gone.
    Disconnected,
}

/// Why the responder has no request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Idle {
    /// Not yet (or, after a deadline, not in time).
    NotYet,
    /// The requester is gone, or a restart superseded this responder.
    Disconnected,
}

fn slot_of(seq: u32, depth: usize) -> usize {
    seq as usize % depth
}

#[derive(Debug)]
pub(crate) struct Requester<M: Mem, N: Notify, L: Listen> {
    mem: M,
    /// Notified after each request.
    request_notify: N,
    /// Waited on for replies.
    reply_listen: L,
    shape: Shape,
    epoch: u32,
    next: u32,
    /// The requests whose wait timed out and whose reply has not been seen to arrive, by slot.
    abandoned: Box<[Option<u32>]>,
    /// The last other-epoch stamp counted as stale, so one stale reply is counted once.
    last_stale: u64,
    counters: RequesterCounters,
}

impl<M: Mem, N: Notify, L: Listen> Requester<M, N, L> {
    pub(crate) fn new(mem: M, request_notify: N, reply_listen: L, shape: Shape) -> Self {
        let epoch = mem.cell(Cell::Epoch).load(Ordering::Acquire) as u32;
        Requester {
            mem,
            request_notify,
            reply_listen,
            shape,
            epoch,
            next: 1,
            abandoned: vec![None; shape.depth].into_boxed_slice(),
            last_stale: 0,
            counters: RequesterCounters::default(),
        }
    }

    pub(crate) fn mem(&self) -> &M {
        &self.mem
    }

    pub(crate) fn counters(&self) -> RequesterCounters {
        self.counters
    }

    pub(crate) fn restart(&mut self) {
        self.epoch = next_epoch(self.epoch);
        // The old responder reads the epoch first, then finds nothing it may answer.
        self.mem
            .cell(Cell::Epoch)
            .store(u64::from(self.epoch), Ordering::Release);
        self.mem.cell(Cell::RequestHead).store(0, Ordering::Release);
        self.mem.cell(Cell::ReplyHead).store(0, Ordering::Release);
        self.next = 1;
        for entry in &mut self.abandoned {
            if entry.take().is_some() {
                self.counters.skipped += 1;
            }
        }
        self.last_stale = 0;
    }

    pub(crate) fn send(&mut self, request: &[u8]) -> Result<Seq, SendError> {
        if request.len() > self.shape.request_len {
            return Err(SendError::TooLong {
                len: request.len(),
                max: self.shape.request_len,
            });
        }
        if self.mem.cell(Cell::ResponderGone).load(Ordering::Acquire) == gone(self.epoch) {
            return Err(SendError::Disconnected);
        }
        let seq = self.next;
        self.next = seq.wrapping_add(1);
        let slot = slot_of(seq, self.shape.depth);
        let word = self.mem.cell(Cell::RequestStamp(slot));
        seqlock::write_begin(word);
        self.mem
            .cell(Cell::RequestLen(slot))
            .store(request.len() as u64, Ordering::Relaxed);
        self.mem.write(Part::Request(slot), request);
        let stamp = stamp(self.epoch, seq);
        seqlock::write_end(word, stamp);
        self.mem
            .cell(Cell::RequestHead)
            .store(stamp, Ordering::Release);
        self.request_notify.notify();
        Ok(Seq(seq))
    }

    /// The reply to `seq` if it is there.
    pub(crate) fn try_recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, Miss> {
        self.reap_late(seq);
        let result = self.poll(seq, buf);
        self.reap_late(seq);
        result
    }

    /// The reply to `seq`, waiting for it until `deadline`. A request that times out is
    /// remembered, so its reply is counted if it comes.
    pub(crate) fn recv_deadline(
        &mut self,
        seq: Seq,
        deadline: Instant,
        buf: &mut [u8],
    ) -> Result<usize, Miss> {
        self.reap_late(seq);
        let result = self.wait_for(seq, deadline, buf);
        // A late reply may have landed while this one was waited for.
        self.reap_late(seq);
        result
    }

    fn wait_for(&mut self, seq: Seq, deadline: Instant, buf: &mut [u8]) -> Result<usize, Miss> {
        loop {
            match self.poll(seq, buf) {
                Err(Miss::NotYet) => {}
                done => return done,
            }
            if self.reply_listen.wait(deadline) == Wake::TimedOut {
                break;
            }
        }
        // One look more: the reply may have landed as time ran out.
        match self.poll(seq, buf) {
            Err(Miss::NotYet) => {
                let slot = slot_of(seq.0, self.shape.depth);
                if self.abandoned[slot].replace(seq.0).is_some() {
                    self.counters.skipped += 1;
                }
                Err(Miss::NotYet)
            }
            done => done,
        }
    }

    fn poll(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, Miss> {
        // The order matters: gone, then the head, then the slot. A responder that replied and
        // dropped is seen replied; a head that is past the request is read before the slot it
        // published.
        let gone_now =
            self.mem.cell(Cell::ResponderGone).load(Ordering::Acquire) == gone(self.epoch);
        let head = self.mem.cell(Cell::ReplyHead).load(Ordering::Acquire);
        let slot = slot_of(seq.0, self.shape.depth);
        let word = self.mem.cell(Cell::ReplyStamp(slot));
        let want = stamp(self.epoch, seq.0);
        match seqlock::read_begin(word) {
            Read::Published(found) if found == want => {
                let len = self.mem.cell(Cell::ReplyLen(slot)).load(Ordering::Relaxed);
                let len = usize::try_from(len)
                    .map_or(self.shape.reply_len, |len| len.min(self.shape.reply_len));
                let n = len.min(buf.len());
                self.mem.read(Part::Reply(slot), &mut buf[..n]);
                if seqlock::read_retry(word, found) {
                    self.counters.torn += 1;
                    return Err(Miss::Skipped);
                }
                // Asked for again after a timeout and here after all: not late.
                if self.abandoned[slot] == Some(seq.0) {
                    self.abandoned[slot] = None;
                }
                return Ok(n);
            }
            Read::Published(found) => {
                // Another epoch's reply, as an old responder leaves it.
                if parts(found).is_some_and(|(epoch, _)| !same_epoch(epoch, self.epoch))
                    && found != self.last_stale
                {
                    self.last_stale = found;
                    self.counters.stale += 1;
                }
            }
            Read::Busy | Read::Unwritten => {}
        }
        if seq_in(head, self.epoch).is_some_and(|replied| !is_after(seq.0, replied)) {
            return Err(Miss::Skipped);
        }
        if gone_now {
            return Err(Miss::Disconnected);
        }
        Err(Miss::NotYet)
    }

    /// Settles the requests whose wait timed out and whose reply has since come, or been passed;
    /// all but `asking`, which the caller is asking for again.
    fn reap_late(&mut self, asking: Seq) {
        let head = self.mem.cell(Cell::ReplyHead).load(Ordering::Acquire);
        let Some(replied) = seq_in(head, self.epoch) else {
            return;
        };
        for slot in 0..self.abandoned.len() {
            let Some(seq) = self.abandoned[slot] else {
                continue;
            };
            if is_after(seq, replied) || seq == asking.0 {
                continue;
            }
            self.abandoned[slot] = None;
            let word = self.mem.cell(Cell::ReplyStamp(slot));
            if seqlock::read_begin(word) == Read::Published(stamp(self.epoch, seq)) {
                self.counters.late += 1;
            } else {
                self.counters.skipped += 1;
            }
        }
    }
}

impl<M: Mem, N: Notify, L: Listen> Drop for Requester<M, N, L> {
    fn drop(&mut self) {
        // Say so, and wake the responder so it finds out now.
        self.mem
            .cell(Cell::RequesterGone)
            .store(gone(self.epoch), Ordering::Release);
        self.request_notify.notify();
    }
}

#[derive(Debug)]
pub(crate) struct Responder<M: Mem, N: Notify, L: Listen> {
    mem: M,
    /// Waited on for requests.
    request_listen: L,
    /// Notified after each reply.
    reply_notify: N,
    shape: Shape,
    epoch: u32,
    /// The newest request taken in this epoch; 0 before the first, as numbers start at 1.
    last_taken: u32,
    counters: ResponderCounters,
}

impl<M: Mem, N: Notify, L: Listen> Responder<M, N, L> {
    pub(crate) fn new(mem: M, request_listen: L, reply_notify: N, shape: Shape) -> Self {
        let epoch = mem.cell(Cell::Epoch).load(Ordering::Acquire) as u32;
        Responder {
            mem,
            request_listen,
            reply_notify,
            shape,
            epoch,
            last_taken: 0,
            counters: ResponderCounters::default(),
        }
    }

    pub(crate) fn counters(&self) -> ResponderCounters {
        self.counters
    }

    pub(crate) fn try_recv(&mut self, buf: &mut [u8]) -> Result<Request, Idle> {
        self.poll(buf)
    }

    pub(crate) fn recv_deadline(
        &mut self,
        deadline: Instant,
        buf: &mut [u8],
    ) -> Result<Request, Idle> {
        loop {
            match self.poll(buf) {
                Err(Idle::NotYet) => {}
                done => return done,
            }
            if self.request_listen.wait(deadline) == Wake::TimedOut {
                break;
            }
        }
        self.poll(buf)
    }

    fn poll(&mut self, buf: &mut [u8]) -> Result<Request, Idle> {
        // Gone first, then the head: a requester that sent and dropped is seen sent.
        let gone_now =
            self.mem.cell(Cell::RequesterGone).load(Ordering::Acquire) == gone(self.epoch);
        // Bounded: a requester that keeps overwriting the slot being read cannot hold this up.
        for _ in 0..2 * self.shape.depth {
            if self.mem.cell(Cell::Epoch).load(Ordering::Acquire) as u32 != self.epoch {
                return Err(Idle::Disconnected);
            }
            let head = self.mem.cell(Cell::RequestHead).load(Ordering::Acquire);
            let Some(seq) = seq_in(head, self.epoch) else {
                break;
            };
            if !is_after(seq, self.last_taken) {
                break;
            }
            let slot = slot_of(seq, self.shape.depth);
            let word = self.mem.cell(Cell::RequestStamp(slot));
            let Read::Published(found) = seqlock::read_begin(word) else {
                continue;
            };
            if found != head {
                continue;
            }
            let len = self
                .mem
                .cell(Cell::RequestLen(slot))
                .load(Ordering::Relaxed);
            let len = usize::try_from(len).map_or(self.shape.request_len, |len| {
                len.min(self.shape.request_len)
            });
            let n = len.min(buf.len());
            self.mem.read(Part::Request(slot), &mut buf[..n]);
            if seqlock::read_retry(word, found) {
                self.counters.torn += 1;
                continue;
            }
            let skipped = seq.wrapping_sub(self.last_taken).wrapping_sub(1);
            self.counters.skipped += u64::from(skipped);
            self.last_taken = seq;
            return Ok(Request {
                seq: Seq(seq),
                len: n,
                skipped,
            });
        }
        if gone_now {
            Err(Idle::Disconnected)
        } else {
            Err(Idle::NotYet)
        }
    }

    pub(crate) fn reply(&mut self, seq: Seq, reply: &[u8]) -> Result<(), ReplyError> {
        if reply.len() > self.shape.reply_len {
            return Err(ReplyError::TooLong {
                len: reply.len(),
                max: self.shape.reply_len,
            });
        }
        if self.mem.cell(Cell::Epoch).load(Ordering::Acquire) as u32 != self.epoch {
            return Err(ReplyError::Superseded);
        }
        if self.mem.cell(Cell::RequesterGone).load(Ordering::Acquire) == gone(self.epoch) {
            return Err(ReplyError::Disconnected);
        }
        let slot = slot_of(seq.0, self.shape.depth);
        let word = self.mem.cell(Cell::ReplyStamp(slot));
        seqlock::write_begin(word);
        self.mem
            .cell(Cell::ReplyLen(slot))
            .store(reply.len() as u64, Ordering::Relaxed);
        self.mem.write(Part::Reply(slot), reply);
        let stamp = stamp(self.epoch, seq.0);
        seqlock::write_end(word, stamp);
        // The head only moves forward: answering an older request after a newer one leaves it.
        let head = self.mem.cell(Cell::ReplyHead);
        if seq_in(head.load(Ordering::Relaxed), self.epoch)
            .is_none_or(|replied| is_after(seq.0, replied))
        {
            head.store(stamp, Ordering::Release);
        }
        self.reply_notify.notify();
        Ok(())
    }
}

impl<M: Mem, N: Notify, L: Listen> Drop for Responder<M, N, L> {
    fn drop(&mut self) {
        self.mem
            .cell(Cell::ResponderGone)
            .store(gone(self.epoch), Ordering::Release);
        self.reply_notify.notify();
    }
}

/// The protocol over plain atomics in a `Vec`, with a notifier nobody hears: the logic of
/// numbers, epochs and counters, which no thread interleaving is needed to reach.
#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    use super::*;
    use crate::stamp::stamp;

    const SHAPE: Shape = Shape {
        request_len: 16,
        reply_len: 16,
        depth: 8,
    };

    #[derive(Clone)]
    struct Words(Arc<(Vec<AtomicU64>, Vec<AtomicU64>)>);

    impl Words {
        fn new() -> Words {
            Words(Arc::new((
                (0..5 + 4 * SHAPE.depth)
                    .map(|_| AtomicU64::new(0))
                    .collect(),
                (0..4 * SHAPE.depth).map(|_| AtomicU64::new(0)).collect(),
            )))
        }

        fn first(part: Part) -> usize {
            match part {
                Part::Request(slot) => slot * 4,
                Part::Reply(slot) => slot * 4 + 2,
            }
        }
    }

    impl Mem for Words {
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
            &self.0.0[index]
        }

        fn read(&self, part: Part, buf: &mut [u8]) {
            for (i, chunk) in buf.chunks_mut(8).enumerate() {
                let word = self.0.1[Words::first(part) + i].load(Ordering::Relaxed);
                chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
            }
        }

        fn write(&self, part: Part, data: &[u8]) {
            for (i, chunk) in data.chunks(8).enumerate() {
                let mut word = [0; 8];
                word[..chunk.len()].copy_from_slice(chunk);
                self.0.1[Words::first(part) + i].store(u64::from_le_bytes(word), Ordering::Relaxed);
            }
        }
    }

    /// A channel that never notifies and whose wait always times out: nothing waits here.
    #[derive(Clone)]
    struct Silent;

    impl Notify for Silent {
        fn notify(&self) {}
    }

    impl Listen for Silent {
        fn wait(&self, _deadline: Instant) -> Wake {
            Wake::TimedOut
        }
    }

    fn ends() -> (
        Requester<Words, Silent, Silent>,
        Responder<Words, Silent, Silent>,
    ) {
        let mem = Words::new();
        (
            Requester::new(mem.clone(), Silent, Silent, SHAPE),
            Responder::new(mem, Silent, Silent, SHAPE),
        )
    }

    fn now() -> Instant {
        Instant::now()
    }

    #[test]
    fn numbers_wrap_without_losing_a_reply() {
        let (mut requester, mut responder) = ends();
        requester.next = u32::MAX - 1;
        responder.last_taken = u32::MAX - 2;
        let mut buf = [0; 16];
        let mut sent = Vec::new();
        for i in 0..4u8 {
            let seq = requester.send(&[i; 4]).unwrap();
            sent.push(seq.get());
            let request = responder.try_recv(&mut buf).unwrap();
            assert_eq!((request.seq, request.len, request.skipped), (seq, 4, 0));
            responder.reply(seq, &[i + 100; 3]).unwrap();
            assert_eq!(requester.try_recv(seq, &mut buf), Ok(3));
            assert_eq!(buf[..3], [i + 100; 3]);
        }
        assert_eq!(sent, [u32::MAX - 1, u32::MAX, 0, 1], "the numbers wrapped");
    }

    #[test]
    fn a_reply_waits_for_nothing_when_it_is_there_and_the_deadline_is_now() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(b"abc").unwrap();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(seq, now(), &mut buf),
            Err(Miss::NotYet)
        );
        let request = responder.try_recv(&mut buf).unwrap();
        responder.reply(request.seq, b"xyz").unwrap();
        assert_eq!(requester.recv_deadline(seq, now(), &mut buf), Ok(3));
        assert_eq!(&buf[..3], b"xyz");
    }

    #[test]
    fn a_reply_past_the_asked_one_answers_at_once() {
        let (mut requester, mut responder) = ends();
        let first = requester.send(&[1]).unwrap();
        let second = requester.send(&[2]).unwrap();
        let third = requester.send(&[3]).unwrap();
        let mut buf = [0; 16];
        // The responder takes the newest and passes over the other two.
        let request = responder.try_recv(&mut buf).unwrap();
        assert_eq!((request.seq, request.skipped, buf[0]), (third, 2, 3));
        assert_eq!(responder.counters().skipped, 2);
        responder.reply(third, &[33]).unwrap();
        // The deadline is far, but a request the responder moved past is answered now.
        let far = now() + Duration::from_secs(3600);
        assert_eq!(
            requester.recv_deadline(first, far, &mut buf),
            Err(Miss::Skipped)
        );
        assert_eq!(
            requester.recv_deadline(second, far, &mut buf),
            Err(Miss::Skipped)
        );
        assert_eq!(requester.recv_deadline(third, far, &mut buf), Ok(1));
        assert_eq!(buf[0], 33);
    }

    #[test]
    fn a_late_reply_is_counted_and_goes_to_no_other_request() {
        let (mut requester, mut responder) = ends();
        let slow = requester.send(&[1]).unwrap();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(slow, now(), &mut buf),
            Err(Miss::NotYet)
        );
        // It arrives after the wait gave up.
        let taken = responder.try_recv(&mut buf).unwrap();
        responder.reply(taken.seq, &[111]).unwrap();
        let next = requester.send(&[2]).unwrap();
        let taken = responder.try_recv(&mut buf).unwrap();
        responder.reply(taken.seq, &[222]).unwrap();
        buf = [0; 16];
        assert_eq!(requester.recv_deadline(next, now(), &mut buf), Ok(1));
        assert_eq!(buf[0], 222, "the reply of the request asked for");
        assert_eq!(requester.counters().late, 1);
        assert_eq!(requester.counters().skipped, 0);
    }

    #[test]
    fn a_timed_out_request_asked_for_again_is_not_late() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[1]).unwrap();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(seq, now(), &mut buf),
            Err(Miss::NotYet)
        );
        let taken = responder.try_recv(&mut buf).unwrap();
        responder.reply(taken.seq, &[9]).unwrap();
        assert_eq!(requester.try_recv(seq, &mut buf), Ok(1));
        let other = requester.send(&[2]).unwrap();
        let _ = requester.try_recv(other, &mut buf);
        assert_eq!(requester.counters().late, 0);
    }

    #[test]
    fn a_request_that_was_never_answered_is_counted_skipped_when_passed() {
        let (mut requester, mut responder) = ends();
        let first = requester.send(&[1]).unwrap();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(first, now(), &mut buf),
            Err(Miss::NotYet)
        );
        let second = requester.send(&[2]).unwrap();
        let taken = responder.try_recv(&mut buf).unwrap();
        assert_eq!(taken.seq, second);
        responder.reply(second, &[2]).unwrap();
        assert_eq!(requester.try_recv(second, &mut buf), Ok(1));
        assert_eq!(
            requester.counters().skipped,
            1,
            "the first never got a reply"
        );
        assert_eq!(requester.counters().late, 0);
    }

    #[test]
    fn a_reply_of_an_old_epoch_is_ignored_even_under_a_reused_number() {
        let (mut requester, mut old) = ends();
        let first = requester.send(&[1]).unwrap();
        let mut buf = [0; 16];
        let taken = old.try_recv(&mut buf).unwrap();
        requester.restart();
        let second = requester.send(&[2]).unwrap();
        assert_eq!(second, first, "numbers start again in the new epoch");
        // The old responder is refused when it looks...
        assert_eq!(old.reply(taken.seq, &[99]), Err(ReplyError::Superseded));
        assert_eq!(old.try_recv(&mut buf), Err(Idle::Disconnected));
        // ...and a reply it had already written is ignored: it is made by hand here, stamped
        // with the old epoch and the number the new request reuses.
        let word = requester
            .mem
            .cell(Cell::ReplyStamp(slot_of(first.0, SHAPE.depth)));
        seqlock::write_begin(word);
        requester
            .mem
            .write(Part::Reply(slot_of(first.0, SHAPE.depth)), &[99]);
        requester
            .mem
            .cell(Cell::ReplyLen(slot_of(first.0, SHAPE.depth)))
            .store(1, Ordering::Relaxed);
        seqlock::write_end(word, stamp(0, first.0));
        requester
            .mem
            .cell(Cell::ReplyHead)
            .store(stamp(0, first.0), Ordering::Release);
        assert_eq!(requester.try_recv(second, &mut buf), Err(Miss::NotYet));
        assert_eq!(requester.counters().stale, 1);
        assert_eq!(requester.try_recv(second, &mut buf), Err(Miss::NotYet));
        assert_eq!(requester.counters().stale, 1, "counted once");
        // The new responder's reply is taken.
        let mut new = Responder::new(requester.mem.clone(), Silent, Silent, SHAPE);
        let taken = new.try_recv(&mut buf).unwrap();
        assert_eq!((taken.seq, buf[0]), (second, 2));
        new.reply(second, &[55]).unwrap();
        assert_eq!(requester.try_recv(second, &mut buf), Ok(1));
        assert_eq!(buf[0], 55);
    }

    #[test]
    fn gone_ends_are_seen_after_what_they_sent() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[7]).unwrap();
        drop(requester);
        let mut buf = [0; 16];
        let request = responder
            .try_recv(&mut buf)
            .expect("the last request is still there");
        assert_eq!(request.seq, seq);
        assert_eq!(responder.try_recv(&mut buf), Err(Idle::Disconnected));
        assert_eq!(responder.reply(seq, &[1]), Err(ReplyError::Disconnected));

        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[7]).unwrap();
        responder.try_recv(&mut buf).unwrap();
        responder.reply(seq, &[8]).unwrap();
        drop(responder);
        assert_eq!(
            requester.try_recv(seq, &mut buf),
            Ok(1),
            "the last reply is still there"
        );
        let seq = requester.send(&[7]);
        assert_eq!(seq, Err(SendError::Disconnected));
    }

    #[test]
    fn payloads_longer_than_the_layout_are_refused() {
        let (mut requester, mut responder) = ends();
        assert_eq!(
            requester.send(&[0; 17]),
            Err(SendError::TooLong { len: 17, max: 16 })
        );
        let seq = requester.send(&[0; 16]).unwrap();
        assert_eq!(
            responder.reply(seq, &[0; 17]),
            Err(ReplyError::TooLong { len: 17, max: 16 })
        );
    }

    #[test]
    fn a_short_buffer_gets_the_first_bytes() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[1, 2, 3, 4, 5]).unwrap();
        let mut small = [0; 2];
        let request = responder.try_recv(&mut small).unwrap();
        assert_eq!((request.len, small), (2, [1, 2]));
        responder.reply(seq, &[9, 8, 7]).unwrap();
        assert_eq!(requester.try_recv(seq, &mut small), Ok(2));
        assert_eq!(small, [9, 8]);
    }

    #[test]
    fn a_ring_that_went_round_skips_the_overwritten_reply() {
        let (mut requester, mut responder) = ends();
        let mut buf = [0; 16];
        let first = requester.send(&[1]).unwrap();
        let taken = responder.try_recv(&mut buf).unwrap();
        responder.reply(taken.seq, &[1]).unwrap();
        // Eight more requests: the ring has eight slots, so the first one's slot is reused.
        let mut last = first;
        for i in 0..8 {
            last = requester.send(&[i + 2]).unwrap();
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[i + 2]).unwrap();
        }
        assert_ne!(last, first);
        assert_eq!(requester.try_recv(first, &mut buf), Err(Miss::Skipped));
        assert_eq!(requester.try_recv(last, &mut buf), Ok(1));
        assert_eq!(buf[0], 9);
    }
}
