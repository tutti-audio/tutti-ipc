use std::io;

/// Why [`Region::create`](crate::Region::create) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The region would not fit the address space: `len` plus the header overflows.
    #[error("a region of {len} bytes is too large")]
    TooLarge {
        /// The requested payload length.
        len: usize,
    },
    /// The operating system refused to create or map the memory object.
    #[error("creating the shared memory object failed")]
    Io(#[from] io::Error),
}

/// Why [`Region::open`](crate::Region::open) refused a handle.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The handle is not a usable shared memory object, or mapping it failed.
    #[error("opening the shared memory handle failed")]
    Io(#[from] io::Error),
    /// The handle number does not fit this platform's handle type.
    #[error("handle {0} is not a handle number of this platform")]
    BadHandle(u64),
    /// The object is smaller than a header, or than the header says it is.
    #[error("the shared memory object is {actual} bytes, the header needs {needed}")]
    TooSmall {
        /// What the object's size or the header's length requires.
        needed: usize,
        /// The size the object has.
        actual: usize,
    },
    /// The first bytes are not the expected magic: this is not the region the caller expects.
    #[error("the region's magic is not the expected one")]
    BadMagic,
    /// The peer wrote a different layout version.
    #[error("the region's version is {theirs}, this side expects {ours}")]
    Version {
        /// The version this side expects.
        ours: u32,
        /// The version in the header.
        theirs: u32,
    },
    /// The peer wrote a different layout fingerprint.
    #[error("the region's layout is {theirs:#x}, this side expects {ours:#x}")]
    Layout {
        /// The fingerprint this side expects.
        ours: u64,
        /// The fingerprint in the header.
        theirs: u64,
    },
    /// Linux: the memory object can still shrink or grow, so a peer could turn an access into
    /// `SIGBUS`; the creator seals it, and this one is not sealed.
    #[error("the memory object is not sealed against shrinking and growing")]
    NotSealed,
}

/// Why [`RegionHandle::share_with`](crate::RegionHandle::share_with) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// The operating system refused to share the object with the child.
    #[error("sharing the object with the child failed")]
    Io(#[from] io::Error),
}

/// An access outside the region or off its alignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RangeError {
    /// `offset .. offset + len` is not inside the region's payload.
    #[error("bytes {offset}..{offset}+{len} are outside a region of {region} bytes")]
    OutOfRange {
        /// The start of the access.
        offset: usize,
        /// Its length.
        len: usize,
        /// The region's payload length.
        region: usize,
    },
    /// A copy's length is not a whole number of 8-byte words.
    #[error("a copy of {len} bytes is not a whole number of 8-byte words")]
    NotWords {
        /// The length of the copy.
        len: usize,
    },
    /// The cell at `offset` is not aligned to its size.
    #[error("offset {offset} is not aligned to {align} bytes")]
    Misaligned {
        /// The start of the access.
        offset: usize,
        /// The alignment the cell needs.
        align: usize,
    },
}
