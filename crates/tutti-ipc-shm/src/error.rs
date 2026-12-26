use std::io;

/// The error returned by [`Region::create`](crate::Region::create).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The length plus the region's header overflows `usize`.
    #[error("a region of {len} bytes is too large")]
    TooLarge {
        /// The requested payload length.
        len: usize,
    },
    /// The operating system refused to create or map the memory.
    #[error("creating the shared memory object failed")]
    Io(#[from] io::Error),
}

/// The error returned by [`Region::open`](crate::Region::open) and
/// [`Region::open_owned`](crate::Region::open_owned).
///
/// The *header* is a few bytes the creator writes at the start of the memory, ahead of your data.
/// It records the [`Format`](crate::Format) and the length.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// The handle is not a shared memory object that can be mapped.
    ///
    /// This includes a number that names no open object.
    #[error("opening the shared memory handle failed")]
    Io(#[from] io::Error),
    /// The number is not a handle that was given to this process.
    ///
    /// It does not fit the system's handle type, it names a standard stream, or it names a handle
    /// this process opened itself. See [`Region::open`](crate::Region::open).
    #[error("handle {0} is not a handle number of this platform")]
    BadHandle(u64),
    /// The object is smaller than a header, or than its header says it is.
    #[error("the shared memory object is {actual} bytes, the header needs {needed}")]
    TooSmall {
        /// What the object's size or the header's length requires.
        needed: usize,
        /// The size the object has.
        actual: usize,
    },
    /// The magic bytes are not the expected ones: this is some other region.
    #[error("the region's magic is not the expected one")]
    BadMagic,
    /// The creator wrote a different layout version.
    #[error("the region's version is {theirs}, this side expects {ours}")]
    Version {
        /// The version this side expects.
        ours: u32,
        /// The version in the header.
        theirs: u32,
    },
    /// The creator wrote a different layout fingerprint.
    #[error("the region's layout is {theirs:#x}, this side expects {ours:#x}")]
    Layout {
        /// The fingerprint this side expects.
        ours: u64,
        /// The fingerprint in the header.
        theirs: u64,
    },
    /// On Linux, the memory object can still change size.
    ///
    /// A process that shrank it would make the next access end this one with `SIGBUS`. The creator
    /// forbids that by *sealing* the object, and this one is not sealed.
    #[error("the memory object is not sealed against shrinking and growing")]
    NotSealed,
}

/// The error returned when a child cannot be given an object.
///
/// See [`RegionHandle::share_with`](crate::RegionHandle::share_with) and
/// [`Share::handle`](crate::Share::handle).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// The operating system refused to share the object.
    #[error("sharing the object with the child failed")]
    Io(#[from] io::Error),
}

/// The error returned for an access outside a region, or at a wrong alignment.
///
/// See [`Region::read`](crate::Region::read) for an example.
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
