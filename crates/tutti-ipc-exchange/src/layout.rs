use tutti_ipc_shm::Format;

/// Bytes of header: eight cache lines. Each direction's head shares its line with its notification
/// word, which the same side writes just after and the other side reads with it; the epoch, the two
/// "gone" words and the mark that a child's requester has opened have lines of their own.
pub(crate) const HEADER: usize = 512;
pub(crate) const EPOCH: usize = 0;
pub(crate) const REQUEST_HEAD: usize = 64;
pub(crate) const REPLY_HEAD: usize = 128;
pub(crate) const REQUESTER_GONE: usize = 192;
pub(crate) const RESPONDER_GONE: usize = 256;
pub(crate) const REQUEST_NOTIFY: usize = REQUEST_HEAD + 8;
pub(crate) const REPLY_NOTIFY: usize = REPLY_HEAD + 8;
pub(crate) const REQUESTER_OPENED: usize = 448;

/// The magic of an exchange whose child answers, and of one whose child asks: the child's end of
/// the one is refused by the other.
pub(crate) const PARENT_ASKS: [u8; 8] = *b"tuttixch";
pub(crate) const CHILD_ASKS: [u8; 8] = *b"tuttixcr";
const VERSION: u32 = 2;

/// The error returned by [`Layout::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LayoutError {
    /// The depth is not a power of two from [`Layout::MIN_DEPTH`] to [`Layout::MAX_DEPTH`].
    #[error("depth {depth} is not a power of two from 2 to 64")]
    Depth {
        /// The refused depth.
        depth: usize,
    },
    /// A length is above [`Layout::MAX_PAYLOAD`].
    #[error("a payload of {len} bytes is above the {max} byte limit")]
    TooLong {
        /// The refused length.
        len: usize,
        /// The limit.
        max: usize,
    },
}

/// The size of an exchange: how long a request and a reply can be, and how many fit at once.
///
/// Both ends are built from equal layouts. The shared memory records the layout, and opening it
/// with another one fails.
///
/// # Examples
///
/// Room for 8 requests of up to 64 bytes, with replies of up to 128:
///
/// ```
/// use tutti_ipc_exchange::Layout;
///
/// let layout = Layout::new(64, 128, 8)?;
/// assert_eq!((layout.request_len(), layout.reply_len(), layout.depth()), (64, 128, 8));
/// # Ok::<(), tutti_ipc_exchange::LayoutError>(())
/// ```
///
/// # How deep
///
/// The requests go into a ring of `depth` slots, each with room for one request and its reply.
/// `depth` requests fit; the next one reuses the oldest slot. A request lost that way reads as
/// [`Skipped`](crate::RecvReplyTimeoutError::Skipped) once the responder has answered a newer one.
/// A responder still copying a request loses that copy once `depth` more have been sent, and takes
/// a newer one.
///
/// # Memory
///
/// The shared memory is `depth` times a request and a reply, plus headers, and every slot is used
/// in turn. So for large payloads choose a small depth. A depth of 2 allows one request in flight
/// and one more sent after the wait for the first gave up.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Layout {
    request_len: usize,
    reply_len: usize,
    depth: usize,
}

/// What the protocol needs of a layout, without its checks (the models build small ones).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Shape {
    pub(crate) request_len: usize,
    pub(crate) reply_len: usize,
    pub(crate) depth: usize,
}

const fn round_up(n: usize, to: usize) -> usize {
    n.div_ceil(to) * to
}

impl Layout {
    /// The smallest depth.
    pub const MIN_DEPTH: usize = 2;
    /// The largest depth.
    pub const MAX_DEPTH: usize = 64;
    /// The longest request or reply, in bytes.
    pub const MAX_PAYLOAD: usize = (1 << 24) - 1;

    /// Creates a layout for requests of up to `request_len` bytes, replies of up to `reply_len`
    /// bytes, and `depth` slots.
    ///
    /// # Errors
    ///
    /// * [`LayoutError::Depth`] if `depth` is not a power of two from 2 to 64. A power of two keeps
    ///   a number in the same slot on both sides when the numbers wrap.
    /// * [`LayoutError::TooLong`] if a length is above [`Layout::MAX_PAYLOAD`].
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_exchange::{Layout, LayoutError};
    ///
    /// assert!(Layout::new(16, 16, 8).is_ok());
    /// assert_eq!(Layout::new(16, 16, 3), Err(LayoutError::Depth { depth: 3 }));
    /// ```
    pub fn new(request_len: usize, reply_len: usize, depth: usize) -> Result<Layout, LayoutError> {
        if !depth.is_power_of_two() || !(Self::MIN_DEPTH..=Self::MAX_DEPTH).contains(&depth) {
            return Err(LayoutError::Depth { depth });
        }
        for len in [request_len, reply_len] {
            if len > Self::MAX_PAYLOAD {
                return Err(LayoutError::TooLong {
                    len,
                    max: Self::MAX_PAYLOAD,
                });
            }
        }
        Ok(Layout {
            request_len,
            reply_len,
            depth,
        })
    }

    /// Returns the longest request in bytes.
    #[must_use]
    pub fn request_len(&self) -> usize {
        self.request_len
    }

    /// Returns the longest reply in bytes.
    #[must_use]
    pub fn reply_len(&self) -> usize {
        self.reply_len
    }

    /// Returns the number of slots.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.depth
    }

    pub(crate) fn shape(&self) -> Shape {
        Shape {
            request_len: self.request_len,
            reply_len: self.reply_len,
            depth: self.depth,
        }
    }

    /// The header both ends check: which side asks ([`PARENT_ASKS`] or [`CHILD_ASKS`]), this
    /// crate's version, and the layout's fingerprint.
    pub(crate) fn format(&self, magic: [u8; 8]) -> Format {
        Format {
            magic,
            version: VERSION,
            layout: ((self.request_len as u64) << 40)
                | ((self.reply_len as u64) << 16)
                | self.depth as u64,
        }
    }

    /// Bytes of the request half of a slot: its stamp, its length, its payload, to a cache line.
    fn request_part(&self) -> usize {
        round_up(16 + round_up(self.request_len, 8), 64)
    }

    fn reply_part(&self) -> usize {
        round_up(16 + round_up(self.reply_len, 8), 64)
    }

    /// The region's payload length.
    pub(crate) fn region_len(&self) -> usize {
        HEADER + self.depth * (self.request_part() + self.reply_part())
    }

    fn slot(&self, slot: usize) -> usize {
        debug_assert!(slot < self.depth);
        HEADER + slot * (self.request_part() + self.reply_part())
    }

    pub(crate) fn request_stamp(&self, slot: usize) -> usize {
        self.slot(slot)
    }

    pub(crate) fn request_len_at(&self, slot: usize) -> usize {
        self.slot(slot) + 8
    }

    pub(crate) fn request_payload(&self, slot: usize) -> usize {
        self.slot(slot) + 16
    }

    pub(crate) fn reply_stamp(&self, slot: usize) -> usize {
        self.slot(slot) + self.request_part()
    }

    pub(crate) fn reply_len_at(&self, slot: usize) -> usize {
        self.slot(slot) + self.request_part() + 8
    }

    pub(crate) fn reply_payload(&self, slot: usize) -> usize {
        self.slot(slot) + self.request_part() + 16
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn depth_is_a_power_of_two_from_2_to_64() {
        for depth in [2, 4, 8, 16, 32, 64] {
            assert!(Layout::new(8, 8, depth).is_ok());
        }
        for depth in [0, 1, 3, 7, 9, 12, 100, 128] {
            assert_eq!(Layout::new(8, 8, depth), Err(LayoutError::Depth { depth }));
        }
    }

    #[test]
    fn payloads_have_a_limit() {
        assert!(Layout::new(Layout::MAX_PAYLOAD, 0, 8).is_ok());
        assert!(matches!(
            Layout::new(Layout::MAX_PAYLOAD + 1, 0, 8),
            Err(LayoutError::TooLong { .. })
        ));
    }

    #[test]
    fn slots_do_not_overlap_and_fit_the_region() {
        for (request, reply, depth) in [(0, 0, 8), (1, 1, 8), (7, 9, 2), (64, 64, 8), (1000, 3, 2)]
        {
            let layout = Layout::new(request, reply, depth).unwrap();
            let mut parts = Vec::new();
            for slot in 0..depth {
                parts.push((
                    layout.request_stamp(slot),
                    layout.request_payload(slot) + request,
                ));
                parts.push((layout.reply_stamp(slot), layout.reply_payload(slot) + reply));
            }
            parts.sort_unstable();
            for pair in parts.windows(2) {
                assert!(pair[0].1 <= pair[1].0, "{pair:?}");
            }
            assert!(parts[0].0 >= HEADER);
            assert!(parts.last().unwrap().1 <= layout.region_len());
            for slot in 0..depth {
                assert_eq!(
                    layout.request_stamp(slot) % 64,
                    0,
                    "a slot starts a cache line"
                );
                assert_eq!(layout.request_payload(slot) % 8, 0);
                assert_eq!(layout.reply_payload(slot) % 8, 0);
            }
        }
    }

    #[test]
    fn a_head_shares_its_cache_line_with_its_notification_word_alone() {
        let line = |offset: usize| offset / 64;
        assert_eq!(line(REQUEST_NOTIFY), line(REQUEST_HEAD));
        assert_eq!(line(REPLY_NOTIFY), line(REPLY_HEAD));
        let mut lines = [
            EPOCH,
            REQUEST_HEAD,
            REPLY_HEAD,
            REQUESTER_GONE,
            RESPONDER_GONE,
            REQUESTER_OPENED,
        ]
        .map(line);
        lines.sort_unstable();
        assert!(lines.windows(2).all(|pair| pair[0] < pair[1]), "{lines:?}");
        // The heads are 8 bytes and the words after them 4.
        const { assert!(REQUEST_NOTIFY >= REQUEST_HEAD + 8 && REPLY_NOTIFY >= REPLY_HEAD + 8) };
    }

    #[test]
    fn the_fingerprint_tells_layouts_apart() {
        let fingerprint = |request, reply, depth| {
            let layout = Layout::new(request, reply, depth).unwrap();
            layout.format(PARENT_ASKS).layout
        };
        let a = fingerprint(16, 32, 8);
        assert_ne!(a, fingerprint(32, 16, 8));
        assert_ne!(a, fingerprint(16, 32, 16));
        assert_ne!(a, fingerprint(17, 32, 8));
    }
}
