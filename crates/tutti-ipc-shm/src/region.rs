#![allow(unsafe_code)]

use std::fmt;
use std::ops::Deref;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};

use crate::error::{CreateError, OpenError, RangeError, ShareError};
use crate::handle::Handle;
use crate::sys;

/// Bytes of header before the payload: magic, version, header length, layout, payload length.
const HEADER: usize = 64;
const MAGIC_AT: usize = 0;
const VERSION_AT: usize = 8;
const HEADER_LEN_AT: usize = 12;
const LAYOUT_AT: usize = 16;
const LEN_AT: usize = 24;

/// What both sides expect of a region's header.
///
/// The creator writes it, the opener compares it: a region made by other code, by another
/// version of this code, or laid out differently is refused before any byte of it is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Format {
    /// Eight bytes that name what the region is for.
    pub magic: [u8; 8],
    /// The layout's version: bump it when the bytes inside the region change meaning.
    pub version: u32,
    /// The caller's fingerprint of what lives in the region (a hash or a packed set of the
    /// sizes it was laid out with): two sides that laid it out differently differ here.
    pub layout: u64,
}

struct Inner {
    mapping: sys::Mapping,
    object: sys::Object,
    /// Payload bytes.
    len: usize,
}

/// A fixed-size memory region shared between processes.
///
/// A parent [`create`](Region::create)s it, [`share_with`](Region::share_with)s it with a child it
/// spawns, and the child [`open`](Region::open)s it from the [`Handle`] it was given. The
/// region is anonymous: no name in the file system or the object namespace reaches it, only an
/// inherited handle.
///
/// Both processes map the whole region. A byte of it can be written by the other process at any
/// moment, so the region offers no `&[u8]` and no `&mut [u8]`: it offers atomic cells
/// ([`atomic_u32`](Region::atomic_u32), [`atomic_u64`](Region::atomic_u64)) and copies
/// ([`read`](Region::read), [`write`](Region::write)) made with relaxed atomic loads and stores,
/// which a racing write can tear but never makes undefined. A protocol over the cells (a sequence
/// number checked before and after a copy, say) says which copies to trust.
///
/// Offsets count from the start of the payload; the header is not addressable. The payload is
/// 64-byte aligned and zeroed at creation. A clone shares the mapping, which lasts until the
/// last clone and the last cell taken from it are dropped.
///
/// # Platform
///
/// - Linux: a `memfd` sealed against shrinking and growing, so no peer can turn an access into
///   `SIGBUS`; [`open`](Region::open) refuses an unsealed one.
/// - macOS 15 and later: a POSIX shared memory object that is unlinked as it is created and
///   sized once. It cannot be sealed. Whether a peer can truncate it afterwards is answered by
///   the `macos_truncate` test in this crate: a second `ftruncate` of a POSIX shared memory
///   object is refused with `EINVAL`, so the size a peer sees cannot change.
/// - Windows: an unnamed pagefile-backed section, which cannot shrink. Its handle is marked
///   inheritable by [`share_with`](Region::share_with) and stays inheritable.
///
/// ```
/// use tutti_ipc_shm::{Format, Region};
/// use std::sync::atomic::Ordering;
///
/// let format = Format { magic: *b"example!", version: 1, layout: 0 };
/// let region = Region::create(64, &format)?;
/// region.atomic_u64(8)?.store(7, Ordering::Release);
/// let mut bytes = [0; 8];
/// region.read(8, &mut bytes)?;
/// assert_eq!(u64::from_ne_bytes(bytes), 7);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone)]
pub struct Region {
    inner: Arc<Inner>,
}

impl fmt::Debug for Region {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Region")
            .field("len", &self.inner.len)
            .finish_non_exhaustive()
    }
}

impl Region {
    /// Creates a zeroed region of `len` payload bytes and stamps `format` into its header.
    ///
    /// The magic is stored last, with release ordering: a peer that reads the magic sees the rest
    /// of the header.
    ///
    /// # Errors
    ///
    /// [`CreateError::TooLarge`] when `len` plus the header overflows, [`CreateError::Io`] when
    /// the system refuses the memory object or its mapping.
    pub fn create(len: usize, format: &Format) -> Result<Region, CreateError> {
        let size = len
            .checked_add(HEADER)
            .ok_or(CreateError::TooLarge { len })?;
        let (object, mapping) = sys::create_object(size)?;
        debug_assert!(mapping.len() >= size);
        header_u32(&mapping, VERSION_AT).store(format.version, Ordering::Relaxed);
        header_u32(&mapping, HEADER_LEN_AT).store(HEADER as u32, Ordering::Relaxed);
        header_u64(&mapping, LAYOUT_AT).store(format.layout, Ordering::Relaxed);
        header_u64(&mapping, LEN_AT).store(len as u64, Ordering::Relaxed);
        header_u64(&mapping, MAGIC_AT).store(u64::from_ne_bytes(format.magic), Ordering::Release);
        Ok(Region {
            inner: Arc::new(Inner {
                mapping,
                object,
                len,
            }),
        })
    }

    /// Opens the region a parent shared, from the [`Handle`] [`share_with`](Region::share_with)
    /// returned there.
    ///
    /// Checks the header against `format` and the object's size against the header before any
    /// payload byte is used. The inherited descriptor or handle is duplicated; the original stays
    /// open in this process until it exits (on Unix it is marked close-on-exec, so this process's
    /// own children do not inherit it).
    ///
    /// # Errors
    ///
    /// [`OpenError::BadMagic`], [`OpenError::Version`] and [`OpenError::Layout`] when the header
    /// is not `format`; [`OpenError::TooSmall`] when the object is shorter than its header says;
    /// [`OpenError::NotSealed`] on Linux for an object that can still shrink;
    /// [`OpenError::BadHandle`] and [`OpenError::Io`] when `handle` is not a mappable object.
    pub fn open(handle: Handle, format: &Format) -> Result<Region, OpenError> {
        let raw = handle.get().ok_or(OpenError::BadHandle(u64::MAX))?;
        let (object, mapping) = sys::open_object(raw).map_err(|error| match error {
            sys::ObjectError::Io(error) => OpenError::Io(error),
            sys::ObjectError::BadHandle(raw) => OpenError::BadHandle(raw),
            sys::ObjectError::NotSealed => OpenError::NotSealed,
        })?;
        if mapping.len() < HEADER {
            return Err(OpenError::TooSmall {
                needed: HEADER,
                actual: mapping.len(),
            });
        }
        let magic = header_u64(&mapping, MAGIC_AT).load(Ordering::Acquire);
        if magic != u64::from_ne_bytes(format.magic) {
            return Err(OpenError::BadMagic);
        }
        let version = header_u32(&mapping, VERSION_AT).load(Ordering::Relaxed);
        if version != format.version {
            return Err(OpenError::Version {
                ours: format.version,
                theirs: version,
            });
        }
        let layout = header_u64(&mapping, LAYOUT_AT).load(Ordering::Relaxed);
        if layout != format.layout {
            return Err(OpenError::Layout {
                ours: format.layout,
                theirs: layout,
            });
        }
        let len = header_u64(&mapping, LEN_AT).load(Ordering::Relaxed);
        let actual = mapping.len();
        let len = usize::try_from(len)
            .ok()
            .filter(|len| {
                len.checked_add(HEADER)
                    .is_some_and(|needed| needed <= actual)
            })
            .ok_or(OpenError::TooSmall {
                needed: usize::try_from(len)
                    .unwrap_or(usize::MAX)
                    .saturating_add(HEADER),
                actual,
            })?;
        Ok(Region {
            inner: Arc::new(Inner {
                mapping,
                object,
                len,
            }),
        })
    }

    /// Arranges for the child that `command` spawns to inherit this region, and returns the
    /// [`Handle`] to give the child (as an argument or a variable) for [`Region::open`].
    ///
    /// Call it before `command.spawn()` and keep the region alive until the spawn returns. On
    /// Unix the child gets the descriptor at the same number (the call adds a `pre_exec` step to
    /// `command`; every other descriptor stays close-on-exec). On Windows the section's handle is
    /// marked inheritable and stays so, and std's `Command` spawns with handle inheritance on, so
    /// any child spawned while the region lives inherits it.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] when the system refuses to mark the handle inheritable.
    pub fn share_with(&self, command: &mut Command) -> Result<Handle, ShareError> {
        Ok(Handle::new(sys::share_with(&self.inner.object, command)?))
    }

    /// Returns the payload length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len
    }

    /// Returns `true` when the payload has no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }

    /// Returns the 32-bit atomic at `offset`.
    ///
    /// # Errors
    ///
    /// [`RangeError`] when the four bytes are not inside the payload or `offset` is not a multiple
    /// of 4.
    pub fn atomic_u32(&self, offset: usize) -> Result<SharedU32, RangeError> {
        let cell = self.cell::<AtomicU32>(offset)?;
        Ok(SharedU32 {
            _region: self.inner.clone(),
            cell,
        })
    }

    /// Returns the 64-bit atomic at `offset`.
    ///
    /// # Errors
    ///
    /// [`RangeError`] when the eight bytes are not inside the payload or `offset` is not a
    /// multiple of 8.
    pub fn atomic_u64(&self, offset: usize) -> Result<SharedU64, RangeError> {
        let cell = self.cell::<AtomicU64>(offset)?;
        Ok(SharedU64 {
            _region: self.inner.clone(),
            cell,
        })
    }

    /// Copies `buf.len()` bytes starting at `offset` into `buf`.
    ///
    /// The copy is made with relaxed atomic loads (8 bytes at a time where aligned), so a peer
    /// writing the same bytes can make it return a mix of old and new words but never undefined
    /// behaviour. Trust the bytes only under a protocol that checks them, such as a sequence
    /// number read before and after.
    ///
    /// # Errors
    ///
    /// [`RangeError::OutOfRange`] when the range is not inside the payload.
    pub fn read(&self, offset: usize, buf: &mut [u8]) -> Result<(), RangeError> {
        let src = self.range(offset, buf.len())?;
        let mut i = 0;
        while i < buf.len() {
            // SAFETY: `src + i` is inside the payload (checked by `range`) and alive for `&self`;
            // the loads are atomic, with the alignment the chunk size needs checked below.
            unsafe {
                let at = src.add(i);
                if buf.len() - i >= 8 && at.align_offset(8) == 0 {
                    let word = AtomicU64::from_ptr(at.cast()).load(Ordering::Relaxed);
                    buf[i..i + 8].copy_from_slice(&word.to_ne_bytes());
                    i += 8;
                } else {
                    buf[i] = AtomicU8::from_ptr(at).load(Ordering::Relaxed);
                    i += 1;
                }
            }
        }
        Ok(())
    }

    /// Copies `data` into the region starting at `offset`, with relaxed atomic stores (8 bytes at
    /// a time where aligned).
    ///
    /// A peer reading the same bytes may see a mix of old and new words; publish the write with a
    /// release store to a sequence number the peer checks.
    ///
    /// # Errors
    ///
    /// [`RangeError::OutOfRange`] when the range is not inside the payload.
    pub fn write(&self, offset: usize, data: &[u8]) -> Result<(), RangeError> {
        let dst = self.range(offset, data.len())?;
        let mut i = 0;
        while i < data.len() {
            // SAFETY: as in `read`: in range, alive, atomic, aligned for the chunk size.
            unsafe {
                let at = dst.add(i);
                if data.len() - i >= 8 && at.align_offset(8) == 0 {
                    let mut word = [0; 8];
                    word.copy_from_slice(&data[i..i + 8]);
                    AtomicU64::from_ptr(at.cast())
                        .store(u64::from_ne_bytes(word), Ordering::Relaxed);
                    i += 8;
                } else {
                    AtomicU8::from_ptr(at).store(data[i], Ordering::Relaxed);
                    i += 1;
                }
            }
        }
        Ok(())
    }

    /// The address of payload byte `offset`, after checking `offset .. offset + len` is inside.
    fn range(&self, offset: usize, len: usize) -> Result<*mut u8, RangeError> {
        let region = self.inner.len;
        match offset.checked_add(len) {
            Some(end) if end <= region => {
                // SAFETY: `HEADER + offset <= HEADER + region <= mapping.len()`, so the result is
                // inside (or one past) the mapping.
                Ok(unsafe { self.inner.mapping.as_ptr().add(HEADER + offset) })
            }
            _ => Err(RangeError::OutOfRange {
                offset,
                len,
                region,
            }),
        }
    }

    fn cell<A>(&self, offset: usize) -> Result<*const A, RangeError> {
        let size = std::mem::size_of::<A>();
        if !offset.is_multiple_of(size) {
            return Err(RangeError::Misaligned {
                offset,
                align: size,
            });
        }
        // The payload starts 64-byte aligned (page aligned mapping plus a 64-byte header), so an
        // offset that is a multiple of `size` is an address that is.
        Ok(self.range(offset, size)?.cast::<A>().cast_const())
    }
}

fn header_u32(mapping: &sys::Mapping, at: usize) -> &AtomicU32 {
    debug_assert!(at.is_multiple_of(4) && at + 4 <= HEADER && mapping.len() >= HEADER);
    // SAFETY: `at` is a multiple of 4 inside the header, which is inside the page-aligned
    // mapping, and the cell lives as long as the mapping; header words are only accessed atomically.
    unsafe { AtomicU32::from_ptr(mapping.as_ptr().add(at).cast()) }
}

fn header_u64(mapping: &sys::Mapping, at: usize) -> &AtomicU64 {
    debug_assert!(at.is_multiple_of(8) && at + 8 <= HEADER && mapping.len() >= HEADER);
    // SAFETY: as for `header_u32`, with a multiple of 8.
    unsafe { AtomicU64::from_ptr(mapping.as_ptr().add(at).cast()) }
}

macro_rules! shared_cell {
    ($name:ident, $atomic:ty, $what:literal) => {
        #[doc = concat!("A ", $what, " atomic in a [`Region`]: dereferences to [`", stringify!($atomic), "`].")]
        ///
        /// A clone keeps the mapping alive, so the cell is valid for as long as it exists.
        #[derive(Clone)]
        pub struct $name {
            _region: Arc<Inner>,
            cell: *const $atomic,
        }

        // SAFETY: the cell is an atomic in a mapping that the `Arc` keeps alive, and atomics
        // are shared between threads by design.
        unsafe impl Send for $name {}
        // SAFETY: as for `Send`.
        unsafe impl Sync for $name {}

        impl Deref for $name {
            type Target = $atomic;

            fn deref(&self) -> &$atomic {
                // SAFETY: `cell` was checked to be in range and aligned when it was made, and
                // `_region` keeps the mapping it points into alive.
                unsafe { &*self.cell }
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_tuple(stringify!($name))
                    .field(&self.load(Ordering::Relaxed))
                    .finish()
            }
        }
    };
}

shared_cell!(SharedU32, AtomicU32, "32-bit");
shared_cell!(SharedU64, AtomicU64, "64-bit");
