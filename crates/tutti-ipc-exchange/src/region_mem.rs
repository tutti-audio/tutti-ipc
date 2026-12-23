//! The protocol's memory over a [`Region`]: every word resolved once, when the exchange is built,
//! so the calls that follow are loads and stores with no lookup and no allocation.

use tutti_ipc_notify::{Listener, Notifier};
use tutti_ipc_shm::{RangeError, Region, SharedU64};

use crate::layout::{EPOCH, Layout, REPLY_HEAD, REQUEST_HEAD, REQUESTER_GONE, RESPONDER_GONE};
use crate::mem::{Cell, Listen, Mem, Notify, Part, Wake};
use crate::sync::{Arc, AtomicU64};

#[derive(Debug)]
pub(crate) struct RegionMem {
    region: Region,
    layout: Layout,
    epoch: SharedU64,
    request_head: SharedU64,
    reply_head: SharedU64,
    requester_gone: SharedU64,
    responder_gone: SharedU64,
    request_stamp: Box<[SharedU64]>,
    request_len: Box<[SharedU64]>,
    reply_stamp: Box<[SharedU64]>,
    reply_len: Box<[SharedU64]>,
}

impl RegionMem {
    /// Resolves the layout's words in `region`: an error if the region is too small for them.
    pub(crate) fn new(region: Region, layout: Layout) -> Result<RegionMem, RangeError> {
        let words = |at: fn(&Layout, usize) -> usize| {
            (0..layout.depth())
                .map(|slot| region.atomic_u64(at(&layout, slot)))
                .collect::<Result<Box<[_]>, _>>()
        };
        // The last byte of the last slot must be inside too.
        let last = layout.region_len();
        if region.len() < last {
            return Err(RangeError::OutOfRange {
                offset: 0,
                len: last,
                region: region.len(),
            });
        }
        Ok(RegionMem {
            epoch: region.atomic_u64(EPOCH)?,
            request_head: region.atomic_u64(REQUEST_HEAD)?,
            reply_head: region.atomic_u64(REPLY_HEAD)?,
            requester_gone: region.atomic_u64(REQUESTER_GONE)?,
            responder_gone: region.atomic_u64(RESPONDER_GONE)?,
            request_stamp: words(Layout::request_stamp)?,
            request_len: words(Layout::request_len_at)?,
            reply_stamp: words(Layout::reply_stamp)?,
            reply_len: words(Layout::reply_len_at)?,
            layout,
            region,
        })
    }

    pub(crate) fn region(&self) -> &Region {
        &self.region
    }
}

impl Mem for RegionMem {
    fn cell(&self, cell: Cell) -> &AtomicU64 {
        match cell {
            Cell::Epoch => &self.epoch,
            Cell::RequestHead => &self.request_head,
            Cell::ReplyHead => &self.reply_head,
            Cell::RequesterGone => &self.requester_gone,
            Cell::ResponderGone => &self.responder_gone,
            Cell::RequestStamp(slot) => &self.request_stamp[slot],
            Cell::RequestLen(slot) => &self.request_len[slot],
            Cell::ReplyStamp(slot) => &self.reply_stamp[slot],
            Cell::ReplyLen(slot) => &self.reply_len[slot],
        }
    }

    fn read(&self, part: Part, buf: &mut [u8]) {
        let (offset, room) = self.area(part);
        debug_assert!(buf.len() <= room);
        // Whole words only, as the region copies them: the last word is read into a local word and
        // trimmed. In range: the layout was checked against the region's length, and an area is a
        // whole number of words long.
        let whole = buf.len() & !7;
        self.region
            .read(offset, &mut buf[..whole])
            .expect("the payload is inside the region the layout was checked against");
        if whole < buf.len() {
            let mut tail = [0; 8];
            self.region
                .read(offset + whole, &mut tail)
                .expect("the payload's last word is inside its area");
            let rest = buf.len() - whole;
            buf[whole..].copy_from_slice(&tail[..rest]);
        }
    }

    fn write(&self, part: Part, data: &[u8]) {
        let (offset, room) = self.area(part);
        debug_assert!(data.len() <= room);
        let whole = data.len() & !7;
        self.region
            .write(offset, &data[..whole])
            .expect("the payload is inside the region the layout was checked against");
        if whole < data.len() {
            let mut tail = [0; 8];
            tail[..data.len() - whole].copy_from_slice(&data[whole..]);
            self.region
                .write(offset + whole, &tail)
                .expect("the payload's last word is inside its area");
        }
    }
}

impl RegionMem {
    /// The offset and longest length of a payload area.
    fn area(&self, part: Part) -> (usize, usize) {
        match part {
            Part::Request(slot) => (self.layout.request_payload(slot), self.layout.request_len()),
            Part::Reply(slot) => (self.layout.reply_payload(slot), self.layout.reply_len()),
        }
    }
}

impl Notify for Notifier {
    fn notify(&self) {
        Notifier::notify(self);
    }
}

impl Notify for Arc<Notifier> {
    fn notify(&self) {
        Notifier::notify(self);
    }
}

impl Listen for Listener {
    fn wait(&self, deadline: Option<std::time::Instant>) -> Wake {
        match deadline {
            Some(deadline) if self.wait_deadline(deadline).timed_out() => Wake::TimedOut,
            Some(_) => Wake::Notified,
            None => {
                Listener::wait(self);
                Wake::Notified
            }
        }
    }
}
