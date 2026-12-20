//! What a slot's sequence word holds: a request or reply's epoch and sequence number in one
//! non-zero word that is never the busy mark.

/// Set in every stamp, so none is zero ("nothing") or `u64::MAX` (busy).
const TAG: u64 = 1 << 62;
/// The epoch is 30 bits, so the tag stays clear of it.
const EPOCH_MASK: u32 = 0x3fff_ffff;

/// The epoch the stamps of a restart carry: restarts wrap at 30 bits.
pub(crate) fn next_epoch(epoch: u32) -> u32 {
    epoch.wrapping_add(1) & EPOCH_MASK
}

/// The stamp of sequence number `seq` in `epoch`.
pub(crate) fn stamp(epoch: u32, seq: u32) -> u64 {
    TAG | (u64::from(epoch & EPOCH_MASK) << 32) | u64::from(seq)
}

/// The word an end writes to say it is gone in `epoch`.
pub(crate) fn gone(epoch: u32) -> u64 {
    stamp(epoch, 0)
}

/// The epoch and sequence number of `word`, if it is a stamp.
pub(crate) fn parts(word: u64) -> Option<(u32, u32)> {
    let known = TAG | (u64::from(EPOCH_MASK) << 32) | u64::from(u32::MAX);
    (word & !known == 0 && word & TAG != 0)
        .then_some(((word >> 32) as u32 & EPOCH_MASK, word as u32))
}

/// Whether two epochs are the same one (an epoch counts in 30 bits).
pub(crate) fn same_epoch(a: u32, b: u32) -> bool {
    a & EPOCH_MASK == b & EPOCH_MASK
}

/// The sequence number of `word` if it is a stamp of `epoch`.
pub(crate) fn seq_in(word: u64, epoch: u32) -> Option<u32> {
    parts(word).and_then(|(e, seq)| same_epoch(e, epoch).then_some(seq))
}

/// Whether `a` is after `b` in wrapping order: ahead by less than half the sequence space.
pub(crate) fn is_after(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) > 0
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn a_stamp_is_never_zero_or_busy_and_reads_back() {
        for epoch in [0, 1, EPOCH_MASK, 12345] {
            for seq in [0, 1, u32::MAX, 77] {
                let word = stamp(epoch, seq);
                assert!(word != 0 && word != u64::MAX);
                assert_eq!(parts(word), Some((epoch, seq)));
                assert_eq!(seq_in(word, epoch), Some(seq));
                assert_eq!(seq_in(word, epoch ^ 1), None, "another epoch's stamp");
            }
        }
        assert_eq!(parts(0), None);
        assert_eq!(parts(u64::MAX), None);
        assert_eq!(parts(1), None, "no tag");
    }

    #[test]
    fn order_wraps() {
        assert!(is_after(2, 1));
        assert!(!is_after(1, 2));
        assert!(!is_after(5, 5));
        assert!(is_after(0, u32::MAX), "0 follows u32::MAX");
        assert!(is_after(3, u32::MAX - 3));
        assert!(!is_after(u32::MAX, 0));
    }
}
