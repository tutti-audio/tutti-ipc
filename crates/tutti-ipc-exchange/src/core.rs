//! The request and reply protocol, over any [`Mem`] and [`Notify`] and [`Listen`]: the shipped code
//! runs over a region and notification channels, the loom models over loom's atomics.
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
//! - **Words every responder writes:** `ReplyHead` and the responder's "gone" word are moved by
//!   compare-exchange and only while the writer's epoch is the current one, so a responder that a
//!   restart superseded never undoes what its replacement stored.
//! - **Collect:** the requester reads `ReplyHead` first, then the slot. A stamp equal to the one it
//!   asked for, still equal after the copy, is the reply. Otherwise, if the head is at or past the
//!   request, the responder moved on or the ring went round: the reply will not come
//!   ([`Miss::Skipped`]), answered at once. Otherwise it waits on its listener for the deadline.
//! - **Late:** a reply stamped with another number is never delivered. A request whose wait timed
//!   out is remembered, and when the head later passes it the reply (or its absence) is counted.
//! - **Epoch:** a restart bumps the epoch and resets the numbers. Stamps carry the epoch, so an old
//!   responder's reply to a number the new epoch has reused is not mistaken for the new one's.
//! - **Disconnect:** another thread of an end's process may declare its peer gone
//!   ([`Disconnect`]): it raises a flag, then notifies the end's own listener, so a wait already
//!   under way looks again. The flag names the end's generation (for a requester, one more per
//!   restart), so it says nothing of a responder that came after.
//!
//! Every loop is bounded by the ring's depth, fixed when the exchange is built.

use std::time::Instant;

use crate::error::{ReplyError, SendError};
use crate::layout::Shape;
use crate::mem::{Cell, Listen, Mem, Notify, Part, Wake};
use crate::seqlock::{self, Read};
use crate::stamp::{gone, is_after, next_epoch, parts, same_epoch, seq_in, stamp};
use crate::sync::{Arc, AtomicU64, Ordering};
use crate::types::{Received, RequesterCounts, ResponderCounts, Seq};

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

/// Ends one generation of an end's waits: see [`Requester::disconnect_handle`] and
/// [`Responder::disconnect_handle`].
#[derive(Clone, Debug)]
pub(crate) struct Disconnect<W: Notify> {
    disconnected: Arc<AtomicU64>,
    generation: u64,
    /// Notifies the end's own listener.
    wake: W,
}

impl<W: Notify> Disconnect<W> {
    pub(crate) fn disconnect(&self) {
        // The flag before the notification: a waiter woken by it finds the flag raised. `Release`,
        // so that what this thread saw first (the responder's last reply) is seen with it. The
        // maximum, so that the handle of an earlier generation never takes a later one's back.
        self.disconnected
            .fetch_max(self.generation, Ordering::Release);
        self.wake.notify();
    }
}

/// The slot of `seq` in a ring of `depth` slots. A depth is a power of two ([`Layout::new`]
/// refuses any other), so the mask is the remainder, without a division.
///
/// [`Layout::new`]: crate::Layout::new
fn slot_of(seq: u32, depth: usize) -> usize {
    debug_assert!(depth.is_power_of_two());
    seq as usize & (depth - 1)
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
    /// The newest generation a [`Disconnect`] has ended; 0 for none.
    disconnected: Arc<AtomicU64>,
    /// 1, and one more at each restart. 64 bits: it does not wrap.
    generation: u64,
    counts: RequesterCounts,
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
            disconnected: Arc::new(AtomicU64::new(0)),
            generation: 1,
            counts: RequesterCounts::default(),
        }
    }

    /// The disconnect of the present generation, which `wake` makes the reply listener look at.
    pub(crate) fn disconnect_handle<W: Notify>(&self, wake: W) -> Disconnect<W> {
        Disconnect {
            disconnected: self.disconnected.clone(),
            generation: self.generation,
            wake,
        }
    }

    /// Whether the responder of this epoch has dropped or been disconnected. `Acquire` on both:
    /// what was written before is seen by the reads that follow.
    fn responder_gone(&self) -> bool {
        self.mem.cell(Cell::ResponderGone).load(Ordering::Acquire) == gone(self.epoch)
            || self.disconnected.load(Ordering::Acquire) >= self.generation
    }

    /// The listener replies are waited on, for its settings.
    pub(crate) fn reply_listen_mut(&mut self) -> &mut L {
        &mut self.reply_listen
    }

    pub(crate) fn counts(&self) -> RequesterCounts {
        self.counts
    }

    /// As [`restart`](Requester::restart), and frees the reply slots an old responder left
    /// claimed. Only for a caller that knows the old responder can write no more (its process was
    /// waited on): a claim is what keeps two writers out of one slot, and freeing one whose owner
    /// is only stopped would let the owner's late stores land under the new epoch's stamp.
    pub(crate) fn restart_reclaiming(&mut self) {
        self.restart();
        for slot in 0..self.shape.depth {
            let _ = self.mem.cell(Cell::ReplyStamp(slot)).compare_exchange(
                seqlock::BUSY,
                0,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
    }

    pub(crate) fn restart(&mut self) {
        self.epoch = next_epoch(self.epoch);
        // The old responder reads the epoch first, then finds nothing it may answer. Reply slots
        // are left exactly as they are: a slot an old responder has claimed stays claimed until
        // that responder publishes, so no second writer ever reaches its words.
        self.mem
            .cell(Cell::Epoch)
            .store(u64::from(self.epoch), Ordering::Release);
        self.mem.cell(Cell::RequestHead).store(0, Ordering::Release);
        // A swap, as every other write of this word is a compare-exchange: loom orders read-modify-writes
        // of one word among themselves, but not a plain store against one that races it.
        self.mem.cell(Cell::ReplyHead).swap(0, Ordering::Release);
        self.next = 1;
        self.generation += 1;
        for entry in &mut self.abandoned {
            if entry.take().is_some() {
                self.counts.skipped += 1;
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
        if self.responder_gone() {
            return Err(SendError::Disconnected);
        }
        let seq = self.next;
        self.next = seq.wrapping_add(1);
        let slot = slot_of(seq, self.shape.depth);
        let word = self.mem.cell(Cell::RequestStamp(slot));
        // The slot is reused: if it holds a request of this epoch that the responder has neither
        // answered nor passed over, that request is lost to the ring.
        let replied = seq_in(
            self.mem.cell(Cell::ReplyHead).load(Ordering::Acquire),
            self.epoch,
        );
        if seq_in(word.load(Ordering::Relaxed), self.epoch)
            .is_some_and(|old| replied.is_none_or(|replied| is_after(old, replied)))
        {
            self.counts.overwritten += 1;
        }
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
        Ok(Seq {
            epoch: self.epoch,
            number: seq,
        })
    }

    /// The reply to `seq` if it is there.
    pub(crate) fn try_recv(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, Miss> {
        self.reap_late(seq);
        let result = self.poll(seq, buf);
        self.reap_late(seq);
        result
    }

    /// The reply to `seq`, waiting for it until `deadline`, or with none for as long as it takes.
    /// A request that times out is remembered, so its reply is counted if it comes.
    pub(crate) fn recv_deadline(
        &mut self,
        seq: Seq,
        deadline: Option<Instant>,
        buf: &mut [u8],
    ) -> Result<usize, Miss> {
        self.reap_late(seq);
        let result = self.wait_for(seq, deadline, buf);
        // A late reply may have landed while this one was waited for.
        self.reap_late(seq);
        result
    }

    fn wait_for(
        &mut self,
        seq: Seq,
        deadline: Option<Instant>,
        buf: &mut [u8],
    ) -> Result<usize, Miss> {
        loop {
            match self.poll(seq, buf) {
                Err(Miss::NotYet) => {}
                done => return done,
            }
            // The clock is read after every look, so a peer that keeps notifying cannot hold the
            // wait past the deadline; a deadline already past never reaches the listener.
            if deadline.is_some_and(|deadline| Instant::now() >= deadline)
                || self.reply_listen.wait(deadline) == Wake::TimedOut
            {
                break;
            }
        }
        // One look more: the reply may have landed as time ran out.
        match self.poll(seq, buf) {
            Err(Miss::NotYet) => {
                let slot = slot_of(seq.number, self.shape.depth);
                // Another request left this slot unsettled; the same one timing out again is
                // still awaited.
                if self.abandoned[slot]
                    .replace(seq.number)
                    .is_some_and(|other| other != seq.number)
                {
                    self.counts.skipped += 1;
                }
                Err(Miss::NotYet)
            }
            done => done,
        }
    }

    fn poll(&mut self, seq: Seq, buf: &mut [u8]) -> Result<usize, Miss> {
        // A request from before a restart was forgotten with its epoch; its number may name
        // another request by now.
        if !same_epoch(seq.epoch, self.epoch) {
            return Err(Miss::Skipped);
        }
        // The order matters: gone, then the head, then the slot. A responder that replied and
        // dropped is seen replied; a head that is past the request is read before the slot it
        // published.
        let gone_now = self.responder_gone();
        let head = self.mem.cell(Cell::ReplyHead).load(Ordering::Acquire);
        let slot = slot_of(seq.number, self.shape.depth);
        let word = self.mem.cell(Cell::ReplyStamp(slot));
        let want = stamp(self.epoch, seq.number);
        match seqlock::read_begin(word) {
            Read::Published(found) if found == want => {
                let len = self.mem.cell(Cell::ReplyLen(slot)).load(Ordering::Relaxed);
                let len = usize::try_from(len)
                    .map_or(self.shape.reply_len, |len| len.min(self.shape.reply_len));
                let n = len.min(buf.len());
                self.mem.read(Part::Reply(slot), &mut buf[..n]);
                if seqlock::read_retry(word, found) {
                    self.counts.torn += 1;
                    return Err(Miss::Skipped);
                }
                // Asked for again after a timeout and here after all: not late.
                if self.abandoned[slot] == Some(seq.number) {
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
                    self.counts.stale += 1;
                }
            }
            Read::Busy | Read::Unwritten => {}
        }
        if seq_in(head, self.epoch).is_some_and(|replied| !is_after(seq.number, replied)) {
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
            let asked = same_epoch(asking.epoch, self.epoch) && seq == asking.number;
            if is_after(seq, replied) || asked {
                continue;
            }
            self.abandoned[slot] = None;
            let word = self.mem.cell(Cell::ReplyStamp(slot));
            if seqlock::read_begin(word) == Read::Published(stamp(self.epoch, seq)) {
                self.counts.late += 1;
            } else {
                self.counts.skipped += 1;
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
    counts: ResponderCounts,
    /// Raised to 1 by a [`Disconnect`]. A responder has one generation.
    disconnected: Arc<AtomicU64>,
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
            counts: ResponderCounts::default(),
            disconnected: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The disconnect of the requester, which `wake` makes the request listener look at.
    pub(crate) fn disconnect_handle<W: Notify>(&self, wake: W) -> Disconnect<W> {
        Disconnect {
            disconnected: self.disconnected.clone(),
            generation: 1,
            wake,
        }
    }

    fn disconnected(&self) -> bool {
        self.disconnected.load(Ordering::Acquire) != 0
    }

    pub(crate) fn counts(&self) -> ResponderCounts {
        self.counts
    }

    pub(crate) fn try_recv(&mut self, buf: &mut [u8]) -> Result<Received, Idle> {
        self.poll(buf)
    }

    /// The next request, waiting for it until `deadline`, or with none for as long as it takes.
    pub(crate) fn recv_deadline(
        &mut self,
        deadline: Option<Instant>,
        buf: &mut [u8],
    ) -> Result<Received, Idle> {
        loop {
            match self.poll(buf) {
                Err(Idle::NotYet) => {}
                done => return done,
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline)
                || self.request_listen.wait(deadline) == Wake::TimedOut
            {
                break;
            }
        }
        self.poll(buf)
    }

    fn poll(&mut self, buf: &mut [u8]) -> Result<Received, Idle> {
        // A disconnect stops this end at once: a request still waiting is not taken, so a
        // requester that goes on sending cannot put the stop off.
        if self.disconnected() {
            return Err(Idle::Disconnected);
        }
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
                self.counts.torn += 1;
                continue;
            }
            let skipped = seq.wrapping_sub(self.last_taken).wrapping_sub(1);
            self.counts.skipped += u64::from(skipped);
            self.last_taken = seq;
            return Ok(Received {
                seq: Seq {
                    epoch: self.epoch,
                    number: seq,
                },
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

    fn superseded(&self) -> bool {
        self.mem.cell(Cell::Epoch).load(Ordering::Acquire) as u32 != self.epoch
    }

    /// Why a claim failed: a restart, or another writer in the slot (an old responder's reply
    /// still being written).
    fn lost_claim(&self) -> ReplyError {
        if self.superseded() {
            ReplyError::Superseded
        } else {
            ReplyError::Busy
        }
    }

    /// Stores `new` in a word that every responder of the exchange writes, unless a restart has
    /// superseded this one or `keeps` says that the value there stays.
    ///
    /// The value is loaded `Acquire` before the epoch is looked at: if a later responder stored it,
    /// its epoch is seen too. The compare-exchange then replaces only that value, so a store made
    /// after the look is not undone. Bounded, as every loop here is.
    fn store_unless_superseded(&self, cell: Cell, new: u64, keeps: impl Fn(u64) -> bool) {
        let word = self.mem.cell(cell);
        let mut current = word.load(Ordering::Acquire);
        for _ in 0..2 * self.shape.depth {
            if self.superseded() || keeps(current) {
                return;
            }
            match word.compare_exchange(current, new, Ordering::Release, Ordering::Acquire) {
                Ok(_) => return,
                Err(found) => current = found,
            }
        }
    }

    pub(crate) fn reply(&mut self, seq: Seq, reply: &[u8]) -> Result<(), ReplyError> {
        if reply.len() > self.shape.reply_len {
            return Err(ReplyError::TooLong {
                len: reply.len(),
                max: self.shape.reply_len,
            });
        }
        if self.superseded() {
            return Err(ReplyError::Superseded);
        }
        if self.mem.cell(Cell::RequesterGone).load(Ordering::Acquire) == gone(self.epoch)
            || self.disconnected()
        {
            return Err(ReplyError::Disconnected);
        }
        let slot = slot_of(seq.number, self.shape.depth);
        let word = self.mem.cell(Cell::ReplyStamp(slot));
        let stamp = stamp(self.epoch, seq.number);
        // Claim the slot before writing a word of it: the claim is a compare-exchange from the
        // stamp read here, so a writer that finds the slot changed or busy writes nothing. That
        // keeps the slot's seqlock to one writer: a second reply to this number, or an old
        // responder racing a new one after a restart, fails here instead of mixing words.
        let current = word.load(Ordering::Acquire);
        if current == stamp {
            return Err(ReplyError::AlreadyReplied);
        }
        if current == seqlock::BUSY || !seqlock::write_claim(word, current) {
            return Err(self.lost_claim());
        }
        // A restart that came between the check above and the claim: nothing was written yet, so
        // give the slot back as it was.
        if self.superseded() {
            seqlock::write_release(word, current);
            return Err(ReplyError::Superseded);
        }
        self.mem
            .cell(Cell::ReplyLen(slot))
            .store(reply.len() as u64, Ordering::Relaxed);
        self.mem.write(Part::Reply(slot), reply);
        seqlock::write_end(word, stamp);
        // The head only moves forward: answering an older request after a newer one leaves it.
        self.store_unless_superseded(Cell::ReplyHead, stamp, |head| {
            seq_in(head, self.epoch).is_some_and(|replied| !is_after(seq.number, replied))
        });
        self.reply_notify.notify();
        Ok(())
    }
}

impl<M: Mem, N: Notify, L: Listen> Drop for Responder<M, N, L> {
    fn drop(&mut self) {
        self.store_unless_superseded(Cell::ResponderGone, gone(self.epoch), |_| false);
        self.reply_notify.notify();
    }
}

/// The protocol over plain atomics in a `Vec`, with a notifier nobody hears: the logic of
/// numbers, epochs and counters, which no thread interleaving is needed to reach.
#[cfg(all(test, not(loom)))]
mod tests {
    use std::cell::{self, RefCell};
    use std::rc::Rc;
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
        fn new(depth: usize) -> Words {
            Words(Arc::new((
                (0..5 + 4 * depth).map(|_| AtomicU64::new(0)).collect(),
                (0..4 * depth).map(|_| AtomicU64::new(0)).collect(),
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
        fn wait(&mut self, _deadline: Option<Instant>) -> Wake {
            Wake::TimedOut
        }
    }

    /// [`Words`] that runs a closure inside the next reply's payload write: a responder stopped
    /// there holds its claim and has passed both of its epoch checks.
    #[derive(Clone)]
    struct Stopping(Words, Stop);

    type Stop = Rc<RefCell<Option<Box<dyn FnOnce()>>>>;

    impl Mem for Stopping {
        fn cell(&self, cell: Cell) -> &AtomicU64 {
            self.0.cell(cell)
        }

        fn read(&self, part: Part, buf: &mut [u8]) {
            self.0.read(part, buf);
        }

        fn write(&self, part: Part, data: &[u8]) {
            if matches!(part, Part::Reply(_)) {
                // Taken first: the closure writes a reply of its own.
                let stopped = self.1.borrow_mut().take();
                if let Some(stopped) = stopped {
                    stopped();
                }
            }
            self.0.write(part, data);
        }
    }

    #[test]
    fn a_superseded_responder_leaves_the_new_epochs_reply_head() {
        let stop = Stop::default();
        let mem = Stopping(Words::new(SHAPE.depth), stop.clone());
        let requester = Rc::new(RefCell::new(Requester::new(
            mem.clone(),
            Silent,
            Silent,
            SHAPE,
        )));
        let mut old = Responder::new(mem.clone(), Silent, Silent, SHAPE);
        let mut buf = [0; 16];
        let first = requester.borrow_mut().send(&[1]).unwrap();
        old.try_recv(&mut buf).unwrap();

        let passed_over = Rc::new(cell::Cell::new(None));
        let (shared, found) = (requester.clone(), passed_over.clone());
        *stop.borrow_mut() = Some(Box::new(move || {
            let mut requester = shared.borrow_mut();
            requester.restart();
            let mut new = Responder::new(mem, Silent, Silent, SHAPE);
            requester.send(&[1]).unwrap();
            let second = requester.send(&[2]).unwrap();
            let third = requester.send(&[3]).unwrap();
            let mut buf = [0; 16];
            assert_eq!(new.try_recv(&mut buf).unwrap().seq, third);
            new.reply(third, &[3]).unwrap();
            assert_eq!(requester.try_recv(second, &mut buf), Err(Miss::Skipped));
            found.set(Some(second));
        }));
        old.reply(first, &[9]).unwrap();
        let second = passed_over.get().expect("the old responder was stopped");
        assert_eq!(
            requester.borrow_mut().try_recv(second, &mut buf),
            Err(Miss::Skipped),
            "still passed over after the old responder resumed"
        );
    }

    #[test]
    fn a_superseded_responders_drop_leaves_the_new_epochs_gone_word() {
        let (mut requester, old) = ends();
        requester.restart();
        let new = Responder::new(old.mem.clone(), Silent, Silent, old.shape);
        let seq = requester.send(&[1]).unwrap();
        drop(new);
        drop(old);
        let mut buf = [0; 16];
        assert_eq!(requester.try_recv(seq, &mut buf), Err(Miss::Disconnected));
    }

    /// The smallest ring and the one the other tests were written for.
    const DEPTHS: [usize; 2] = [2, 8];

    fn ends() -> (
        Requester<Words, Silent, Silent>,
        Responder<Words, Silent, Silent>,
    ) {
        ends_of(SHAPE.depth)
    }

    fn ends_of(
        depth: usize,
    ) -> (
        Requester<Words, Silent, Silent>,
        Responder<Words, Silent, Silent>,
    ) {
        let mem = Words::new(depth);
        let shape = Shape { depth, ..SHAPE };
        (
            Requester::new(mem.clone(), Silent, Silent, shape),
            Responder::new(mem, Silent, Silent, shape),
        )
    }

    fn now() -> Instant {
        Instant::now()
    }

    #[test]
    fn numbers_wrap_without_losing_a_reply() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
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
    }

    /// One request in flight over two slots, each given up on before it is answered: every reply
    /// is counted late once, asking again is not a second loss, and the next request is whole.
    #[test]
    fn replies_that_keep_coming_late_to_two_slots_are_each_counted_once() {
        let (mut requester, mut responder) = ends_of(2);
        let mut buf = [0; 16];
        for i in 0..10u8 {
            let slow = requester.send(&[i]).unwrap();
            for _ in 0..3 {
                assert_eq!(
                    requester.recv_deadline(slow, Some(now()), &mut buf),
                    Err(Miss::NotYet)
                );
            }
            let taken = responder.try_recv(&mut buf).unwrap();
            assert_eq!((taken.seq, buf[0], taken.skipped), (slow, i, 0));
            responder.reply(taken.seq, &[i]).unwrap();
            let next = requester.send(&[i + 100]).unwrap();
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[i + 100]).unwrap();
            assert_eq!(requester.try_recv(next, &mut buf), Ok(1));
            assert_eq!(buf[0], i + 100);
        }
        let counts = requester.counts();
        assert_eq!(
            (counts.late, counts.skipped, counts.overwritten, counts.torn),
            (10, 0, 0, 0)
        );
    }

    /// A notifier that counts, to see that a disconnect wakes the requester.
    #[derive(Clone, Default)]
    struct Counted(Arc<std::sync::atomic::AtomicUsize>);

    impl Notify for Counted {
        fn notify(&self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_disconnect_notifies_and_ends_present_and_later_waits() {
        let (mut requester, _responder) = ends();
        let seq = requester.send(&[1]).unwrap();
        let wake = Counted::default();
        let handle = requester.disconnect_handle(wake.clone());
        handle.disconnect();
        assert_eq!(wake.0.load(Ordering::Relaxed), 1, "the waiter is notified");
        let mut buf = [0; 16];
        let far = now() + Duration::from_secs(3600);
        for _ in 0..2 {
            assert_eq!(
                requester.recv_deadline(seq, Some(far), &mut buf),
                Err(Miss::Disconnected)
            );
            assert_eq!(requester.try_recv(seq, &mut buf), Err(Miss::Disconnected));
            assert_eq!(requester.send(&[2]), Err(SendError::Disconnected));
        }
    }

    #[test]
    fn a_disconnected_responder_takes_and_answers_nothing_more() {
        let (mut requester, mut responder) = ends();
        let mut buf = [0; 16];
        requester.send(&[1]).unwrap();
        let taken = responder.try_recv(&mut buf).unwrap();
        requester.send(&[2]).unwrap();
        let wake = Counted::default();
        let handle = responder.disconnect_handle(wake.clone());
        handle.disconnect();
        assert_eq!(wake.0.load(Ordering::Relaxed), 1, "the waiter is notified");
        for _ in 0..2 {
            assert_eq!(responder.try_recv(&mut buf), Err(Idle::Disconnected));
            assert_eq!(
                responder.recv_deadline(None, &mut buf),
                Err(Idle::Disconnected)
            );
            assert_eq!(
                responder.reply(taken.seq, &[9]),
                Err(ReplyError::Disconnected)
            );
        }
    }

    #[test]
    fn a_reply_made_before_the_disconnect_is_still_delivered() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(&[1]).unwrap();
        let mut buf = [0; 16];
        responder.try_recv(&mut buf).unwrap();
        responder.reply(seq, &[8]).unwrap();
        requester.disconnect_handle(Silent).disconnect();
        assert_eq!(requester.try_recv(seq, &mut buf), Ok(1));
        assert_eq!(buf[0], 8);
    }

    #[test]
    fn a_restart_ends_a_disconnect_and_an_old_handle_does_nothing_to_the_new_epoch() {
        let (mut requester, _old) = ends();
        let old = requester.disconnect_handle(Silent);
        old.disconnect();
        requester.restart();
        let seq = requester.send(&[1]).expect("the replacement is not gone");
        old.disconnect();
        let mut buf = [0; 16];
        assert_eq!(requester.try_recv(seq, &mut buf), Err(Miss::NotYet));
        // The new handle works, and the old one firing after it takes nothing back.
        requester.disconnect_handle(Silent).disconnect();
        old.disconnect();
        assert_eq!(requester.try_recv(seq, &mut buf), Err(Miss::Disconnected));

        requester.restart_reclaiming();
        assert!(requester.send(&[1]).is_ok());
    }

    /// The new epoch reuses the numbers, so the old `Seq` and the new one differ only in epoch.
    #[test]
    fn a_seq_from_before_a_restart_is_skipped_and_collects_nothing() {
        let (mut requester, _old) = ends();
        let before = requester.send(&[1]).unwrap();
        requester.restart();
        let after = requester.send(&[2]).unwrap();
        assert_eq!(after.get(), before.get());
        assert_ne!(after, before);
        let mut new = Responder::new(requester.mem.clone(), Silent, Silent, SHAPE);
        let mut buf = [0; 16];
        let taken = new.try_recv(&mut buf).unwrap();
        new.reply(taken.seq, &[42]).unwrap();
        assert_eq!(requester.try_recv(before, &mut buf), Err(Miss::Skipped));
        assert_eq!(
            requester.recv_deadline(before, Some(now()), &mut buf),
            Err(Miss::Skipped)
        );
        assert_eq!(requester.try_recv(after, &mut buf), Ok(1));
        assert_eq!(buf[0], 42);
    }

    #[test]
    fn a_reply_waits_for_nothing_when_it_is_there_and_the_deadline_is_now() {
        let (mut requester, mut responder) = ends();
        let seq = requester.send(b"abc").unwrap();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(seq, Some(now()), &mut buf),
            Err(Miss::NotYet)
        );
        let request = responder.try_recv(&mut buf).unwrap();
        responder.reply(request.seq, b"xyz").unwrap();
        assert_eq!(requester.recv_deadline(seq, Some(now()), &mut buf), Ok(3));
        assert_eq!(&buf[..3], b"xyz");
    }

    #[test]
    fn a_reply_past_the_asked_one_answers_at_once() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let first = requester.send(&[1]).unwrap();
            let second = requester.send(&[2]).unwrap();
            let third = requester.send(&[3]).unwrap();
            let mut buf = [0; 16];
            // The responder takes the newest and passes over the other two.
            let request = responder.try_recv(&mut buf).unwrap();
            assert_eq!((request.seq, request.skipped, buf[0]), (third, 2, 3));
            assert_eq!(responder.counts().skipped, 2);
            responder.reply(third, &[33]).unwrap();
            // The deadline is far, but a request the responder moved past is answered now.
            let far = now() + Duration::from_secs(3600);
            assert_eq!(
                requester.recv_deadline(first, Some(far), &mut buf),
                Err(Miss::Skipped)
            );
            assert_eq!(
                requester.recv_deadline(second, Some(far), &mut buf),
                Err(Miss::Skipped)
            );
            assert_eq!(requester.recv_deadline(third, Some(far), &mut buf), Ok(1));
            assert_eq!(buf[0], 33);
        }
    }

    #[test]
    fn a_late_reply_is_counted_and_goes_to_no_other_request() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let slow = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            assert_eq!(
                requester.recv_deadline(slow, Some(now()), &mut buf),
                Err(Miss::NotYet)
            );
            // It arrives after the wait gave up.
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[111]).unwrap();
            let next = requester.send(&[2]).unwrap();
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[222]).unwrap();
            buf = [0; 16];
            assert_eq!(requester.recv_deadline(next, Some(now()), &mut buf), Ok(1));
            assert_eq!(buf[0], 222, "the reply of the request asked for");
            assert_eq!(requester.counts().late, 1);
            assert_eq!(requester.counts().skipped, 0);
        }
    }

    #[test]
    fn a_timed_out_request_asked_for_again_is_not_late() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let seq = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            assert_eq!(
                requester.recv_deadline(seq, Some(now()), &mut buf),
                Err(Miss::NotYet)
            );
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[9]).unwrap();
            assert_eq!(requester.try_recv(seq, &mut buf), Ok(1));
            let other = requester.send(&[2]).unwrap();
            let _ = requester.try_recv(other, &mut buf);
            assert_eq!(requester.counts().late, 0);
        }
    }

    #[test]
    fn a_request_that_was_never_answered_is_counted_skipped_when_passed() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let first = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            assert_eq!(
                requester.recv_deadline(first, Some(now()), &mut buf),
                Err(Miss::NotYet)
            );
            let second = requester.send(&[2]).unwrap();
            let taken = responder.try_recv(&mut buf).unwrap();
            assert_eq!(taken.seq, second);
            responder.reply(second, &[2]).unwrap();
            assert_eq!(requester.try_recv(second, &mut buf), Ok(1));
            assert_eq!(requester.counts().skipped, 1, "the first never got a reply");
            assert_eq!(requester.counts().late, 0);
        }
    }

    #[test]
    fn a_reply_of_an_old_epoch_is_ignored_even_under_a_reused_number() {
        for depth in DEPTHS {
            let (mut requester, mut old) = ends_of(depth);
            let first = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            let taken = old.try_recv(&mut buf).unwrap();
            requester.restart();
            let second = requester.send(&[2]).unwrap();
            assert_eq!(
                second.get(),
                first.get(),
                "numbers start again in the new epoch"
            );
            // The old responder is refused when it looks...
            assert_eq!(old.reply(taken.seq, &[99]), Err(ReplyError::Superseded));
            assert_eq!(old.try_recv(&mut buf), Err(Idle::Disconnected));
            // ...and a reply it had already written is ignored: it is made by hand here, stamped
            // with the old epoch and the number the new request reuses.
            let word = requester
                .mem
                .cell(Cell::ReplyStamp(slot_of(first.number, depth)));
            seqlock::write_begin(word);
            requester
                .mem
                .write(Part::Reply(slot_of(first.number, depth)), &[99]);
            requester
                .mem
                .cell(Cell::ReplyLen(slot_of(first.number, depth)))
                .store(1, Ordering::Relaxed);
            seqlock::write_end(word, stamp(0, first.number));
            requester
                .mem
                .cell(Cell::ReplyHead)
                .store(stamp(0, first.number), Ordering::Release);
            assert_eq!(requester.try_recv(second, &mut buf), Err(Miss::NotYet));
            assert_eq!(requester.counts().stale, 1);
            assert_eq!(requester.try_recv(second, &mut buf), Err(Miss::NotYet));
            assert_eq!(requester.counts().stale, 1, "counted once");
            // The new responder's reply is taken.
            let mut new = Responder::new(
                requester.mem.clone(),
                Silent,
                Silent,
                Shape { depth, ..SHAPE },
            );
            let taken = new.try_recv(&mut buf).unwrap();
            assert_eq!((taken.seq, buf[0]), (second, 2));
            new.reply(second, &[55]).unwrap();
            assert_eq!(requester.try_recv(second, &mut buf), Ok(1));
            assert_eq!(buf[0], 55);
        }
    }

    #[test]
    fn gone_ends_are_seen_after_what_they_sent() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let seq = requester.send(&[7]).unwrap();
            drop(requester);
            let mut buf = [0; 16];
            let request = responder
                .try_recv(&mut buf)
                .expect("the last request is still there");
            assert_eq!(request.seq, seq);
            assert_eq!(responder.try_recv(&mut buf), Err(Idle::Disconnected));
            assert_eq!(responder.reply(seq, &[1]), Err(ReplyError::Disconnected));

            let (mut requester, mut responder) = ends_of(depth);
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
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let mut buf = [0; 16];
            let first = requester.send(&[1]).unwrap();
            let taken = responder.try_recv(&mut buf).unwrap();
            responder.reply(taken.seq, &[1]).unwrap();
            // A ring's worth more: the first one's slot is reused.
            let mut last = first;
            for i in 0..depth as u8 {
                last = requester.send(&[i + 2]).unwrap();
                let taken = responder.try_recv(&mut buf).unwrap();
                responder.reply(taken.seq, &[i + 2]).unwrap();
            }
            assert_ne!(last, first);
            assert_eq!(requester.try_recv(first, &mut buf), Err(Miss::Skipped));
            assert_eq!(requester.try_recv(last, &mut buf), Ok(1));
            assert_eq!(buf[0], depth as u8 + 1);
        }
    }

    #[test]
    fn a_second_reply_to_the_same_request_is_refused_and_writes_nothing() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let seq = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            responder.try_recv(&mut buf).unwrap();
            responder.reply(seq, &[7; 5]).unwrap();
            assert_eq!(
                responder.reply(seq, &[9; 5]),
                Err(ReplyError::AlreadyReplied)
            );
            assert_eq!(requester.try_recv(seq, &mut buf), Ok(5));
            assert_eq!(buf[..5], [7; 5], "the first reply, untouched");
        }
    }

    #[test]
    fn a_claimed_reply_slot_is_never_written_by_another() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let seq = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            responder.try_recv(&mut buf).unwrap();
            let slot = slot_of(seq.get(), depth);
            // Another writer holds the claim.
            let mem = responder.mem.clone();
            let word = mem.cell(Cell::ReplyStamp(slot));
            word.store(seqlock::BUSY, Ordering::Release);
            assert_eq!(responder.reply(seq, &[9; 5]), Err(ReplyError::Busy));
            assert_eq!(word.load(Ordering::Acquire), seqlock::BUSY, "left as found");
            let mut payload = [0; 16];
            responder.mem.read(Part::Reply(slot), &mut payload);
            assert_eq!(payload, [0; 16], "no word of the slot was written");
        }
    }

    #[test]
    fn a_restart_leaves_a_claimed_slot_to_its_owner_and_reclaiming_frees_it() {
        for (depth, reclaim) in DEPTHS.into_iter().flat_map(|d| [(d, false), (d, true)]) {
            let (mut requester, mut old) = ends_of(depth);
            let seq = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            old.try_recv(&mut buf).unwrap();
            let slot = slot_of(seq.get(), depth);
            // The old responder is inside a reply (or died inside one).
            old.mem
                .cell(Cell::ReplyStamp(slot))
                .store(seqlock::BUSY, Ordering::Release);
            if reclaim {
                requester.restart_reclaiming();
            } else {
                requester.restart();
            }
            let mut new = Responder::new(
                requester.mem.clone(),
                Silent,
                Silent,
                Shape { depth, ..SHAPE },
            );
            let seq = requester.send(&[2]).unwrap();
            new.try_recv(&mut buf).unwrap();
            if reclaim {
                new.reply(seq, &[5]).unwrap();
                assert_eq!(requester.try_recv(seq, &mut buf), Ok(1));
                assert_eq!(buf[0], 5);
            } else {
                assert_eq!(new.reply(seq, &[5]), Err(ReplyError::Busy));
            }
        }
    }

    #[test]
    fn a_reply_after_a_restart_between_the_check_and_the_claim_gives_the_slot_back() {
        for depth in DEPTHS {
            let (mut requester, mut old) = ends_of(depth);
            let seq = requester.send(&[1]).unwrap();
            let mut buf = [0; 16];
            old.try_recv(&mut buf).unwrap();
            let slot = slot_of(seq.get(), depth);
            // The old responder passed its epoch check, then the restart came: what the rest of
            // `reply` does is the claim, which then sees the new epoch.
            requester.restart();
            let mem = old.mem.clone();
            let word = mem.cell(Cell::ReplyStamp(slot));
            let before = word.load(Ordering::Acquire);
            assert!(seqlock::write_claim(word, before));
            assert!(old.superseded());
            seqlock::write_release(word, before);
            assert_eq!(old.reply(seq, &[9]), Err(ReplyError::Superseded));
            assert_eq!(word.load(Ordering::Acquire), before, "nothing was written");
        }
    }

    #[test]
    fn a_lap_is_counted_by_the_requester_that_made_it() {
        for depth in DEPTHS {
            let (mut requester, mut responder) = ends_of(depth);
            let mut buf = [0; 16];
            // A send per slot fills the ring; one more reuses the first slot while its request is
            // unanswered.
            for i in 0..depth as u8 {
                requester.send(&[i]).unwrap();
            }
            assert_eq!(requester.counts().overwritten, 0);
            let lapping = requester.send(&[8]).unwrap();
            assert_eq!(requester.counts().overwritten, 1);
            // Answered requests are not lost to the ring.
            let taken = responder.try_recv(&mut buf).unwrap();
            assert_eq!(taken.seq, lapping, "the responder takes the newest");
            responder.reply(taken.seq, &[1]).unwrap();
            requester.send(&[9]).unwrap();
            assert_eq!(
                requester.counts().overwritten,
                1,
                "the request in the next slot was passed over by the answer to a later one"
            );
        }
    }

    /// A peer that keeps notifying: every wait answers at once, and counts itself.
    #[derive(Clone)]
    struct Chatty(Arc<std::sync::atomic::AtomicUsize>);

    impl Listen for Chatty {
        fn wait(&mut self, _deadline: Option<Instant>) -> Wake {
            assert!(self.0.fetch_add(1, Ordering::Relaxed) < 1000, "never ends");
            Wake::Notified
        }
    }

    impl Notify for Chatty {
        fn notify(&self) {}
    }

    #[test]
    fn a_deadline_already_past_never_reaches_the_listener_whatever_the_peer_does() {
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mem = Words::new(SHAPE.depth);
        let mut requester = Requester::new(
            mem.clone(),
            Chatty(waits.clone()),
            Chatty(waits.clone()),
            SHAPE,
        );
        let mut responder =
            Responder::new(mem, Chatty(waits.clone()), Chatty(waits.clone()), SHAPE);
        let seq = requester.send(&[1]).unwrap();
        let past = Instant::now();
        let mut buf = [0; 16];
        assert_eq!(
            requester.recv_deadline(seq, Some(past), &mut buf),
            Err(Miss::NotYet)
        );
        let _ = responder.try_recv(&mut buf).unwrap();
        assert_eq!(
            responder.recv_deadline(Some(past), &mut buf),
            Err(Idle::NotYet),
            "nothing newer"
        );
        assert_eq!(
            waits.load(Ordering::Relaxed),
            0,
            "a deadline that is past makes no call into the notification layer, hence no system call"
        );
    }

    /// A fixed-seed xorshift, for words that are not the ones the protocol expects.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    #[test]
    fn a_peer_that_scribbles_every_word_cannot_panic_either_end() {
        for depth in DEPTHS {
            let mut rng = Rng(0x2545_f491_4f6c_dd1d);
            for round in 0..300 {
                let (mut requester, mut responder) = ends_of(depth);
                let mut buf = [0; 16];
                for step in 0..6 {
                    // The peer rewrites some of the words (heads, stamps, lengths, epoch, gone words,
                    // payload) with anything; some rounds keep valid-looking stamps.
                    let mem = requester.mem.clone();
                    for word in mem.0.0.iter().chain(mem.0.1.iter()) {
                        match rng.next() % 5 {
                            0 => word.store(rng.next(), Ordering::Relaxed),
                            1 => word.store(u64::MAX, Ordering::Relaxed),
                            2 => word.store(
                                stamp(rng.next() as u32, rng.next() as u32),
                                Ordering::Relaxed,
                            ),
                            _ => {}
                        }
                    }
                    let seq = Seq {
                        epoch: rng.next() as u32,
                        number: rng.next() as u32,
                    };
                    // None of these may panic or loop: every result is one of the named ones.
                    let _ = requester.send(&[round as u8; 7]);
                    let _ = requester.try_recv(seq, &mut buf);
                    let _ = requester.recv_deadline(seq, Some(now()), &mut buf);
                    let _ = responder.try_recv(&mut buf);
                    let _ = responder.recv_deadline(Some(now()), &mut buf);
                    let _ = responder.reply(seq, &[step; 9]);
                    if step == 3 {
                        requester.restart();
                    }
                    let counts = requester.counts();
                    let _ = (counts.late, counts.skipped, counts.torn, counts.stale);
                }
            }
        }
    }
}
