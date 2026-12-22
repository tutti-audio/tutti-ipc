#![allow(unsafe_code)]

use std::fmt;
use std::io;
use std::ops::Deref;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::error::{CreateError, OpenError, RangeError, ShareError};
use crate::handle::Handle;
use crate::share::Share;
use crate::sys::{self, OwnedHandle};

/// Bytes of header before the payload: magic, version, layout, payload length.
const HEADER: usize = 64;
const MAGIC_AT: usize = 0;
const VERSION_AT: usize = 8;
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
/// ([`read`](Region::read), [`write`](Region::write)) made with relaxed atomic loads and stores of
/// whole 8-byte words,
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
/// - Windows: an unnamed pagefile-backed section, which cannot shrink. Nothing is inherited:
///   [`Share::handle`] duplicates the handle into the one child it is for.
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
    /// own children do not inherit it): a process that opens many regions in its life receives
    /// them as owned handles instead ([`open_owned`](Region::open_owned)).
    ///
    /// # Errors
    ///
    /// [`OpenError::BadMagic`], [`OpenError::Version`] and [`OpenError::Layout`] when the header
    /// is not `format`; [`OpenError::TooSmall`] when the object is shorter than its header says;
    /// [`OpenError::NotSealed`] on Linux for an object that can still shrink;
    /// [`OpenError::BadHandle`] and [`OpenError::Io`] when `handle` is not a mappable object.
    pub fn open(handle: Handle, format: &Format) -> Result<Region, OpenError> {
        Region::checked(sys::open_object(handle.get()), format)
    }

    /// Opens a region from a handle this process owns, received in a message from the process that
    /// made it ([`try_clone_to_owned`](Region::try_clone_to_owned) there). The checks are those of
    /// [`open`](Region::open).
    ///
    /// The handle is the region's from here on: it is closed when the last clone and cell are
    /// dropped, or at once if the region is refused. On Unix the descriptor is marked
    /// close-on-exec, whatever it arrived as. On Windows the handle keeps the inheritance it was
    /// made with (`DuplicateHandle` with inheritance off gives one that is not inherited).
    ///
    /// # Errors
    ///
    /// As [`open`](Region::open).
    pub fn open_owned(handle: OwnedHandle, format: &Format) -> Result<Region, OpenError> {
        Region::checked(sys::map_object(handle), format)
    }

    /// An owned duplicate of the region's handle, to send to another process, which opens it with
    /// [`open_owned`](Region::open_owned); as
    /// [`BorrowedFd::try_clone_to_owned`](https://doc.rust-lang.org/std/os/fd/struct.BorrowedFd.html#method.try_clone_to_owned).
    /// The duplicate is not inherited by children, and the sender may drop it once it is sent.
    ///
    /// # Errors
    ///
    /// The system's error when it cannot duplicate the handle.
    pub fn try_clone_to_owned(&self) -> io::Result<OwnedHandle> {
        self.inner.object.0.try_clone()
    }

    /// Checks the header of a mapped object against `format`.
    fn checked(
        mapped: Result<(sys::Object, sys::Mapping), sys::ObjectError>,
        format: &Format,
    ) -> Result<Region, OpenError> {
        let (object, mapping) = mapped.map_err(|error| match error {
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

    /// Arranges for the child that `command` spawns to receive this region, and returns the
    /// [`Share`] to finish after the spawn: [`Share::handle`] gives the number to send the child
    /// for [`Region::open`].
    ///
    /// On Unix the child inherits the descriptor at the same number (the call adds a `pre_exec`
    /// step to `command`, which owns what keeps the descriptor open; every other descriptor stays
    /// close-on-exec). On Windows nothing is inherited; see [`Share`].
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] when the system refuses.
    pub fn share_with(&self, command: &mut Command) -> Result<Share, ShareError> {
        Ok(Share::new(sys::share_with(&self.inner.object, command)?))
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

    /// Copies `buf.len()` bytes starting at `offset` into `buf`, as relaxed atomic loads of whole
    /// 8-byte words.
    ///
    /// A peer writing the same words can make the copy a mix of old and new words but never
    /// undefined behaviour. Trust the bytes only under a protocol that checks them, such as a
    /// sequence number read before and after. The one access width is a word, so that a copy and a
    /// peer's copy of the same bytes never overlap at different widths; a caller with a length
    /// that is not a multiple of 8 copies the words and trims.
    ///
    /// # Errors
    ///
    /// [`RangeError::OutOfRange`] when the range is not inside the payload;
    /// [`RangeError::Misaligned`] when `offset` is not a multiple of 8;
    /// [`RangeError::NotWords`] when `buf.len()` is not.
    pub fn read(&self, offset: usize, buf: &mut [u8]) -> Result<(), RangeError> {
        let src = self.words(offset, buf.len())?;
        for (i, chunk) in buf.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            // SAFETY: `words` checked that `offset .. offset + buf.len()` is inside the payload and
            // 8-aligned, and the mapping lives for `&self`; the load is atomic.
            let word =
                unsafe { AtomicU64::from_ptr(src.add(i * 8).cast()).load(Ordering::Relaxed) };
            *chunk = word.to_ne_bytes();
        }
        Ok(())
    }

    /// Copies `data` into the region starting at `offset`, as relaxed atomic stores of whole 8-byte
    /// words.
    ///
    /// A peer reading the same bytes may see a mix of old and new words; publish the write with a
    /// release store to a sequence number the peer checks.
    ///
    /// # Errors
    ///
    /// As [`read`](Region::read).
    pub fn write(&self, offset: usize, data: &[u8]) -> Result<(), RangeError> {
        let dst = self.words(offset, data.len())?;
        for (i, chunk) in data.as_chunks::<8>().0.iter().enumerate() {
            // SAFETY: as in `read`.
            unsafe {
                AtomicU64::from_ptr(dst.add(i * 8).cast())
                    .store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// The address of payload byte `offset`, after checking the range is inside and made of whole,
    /// aligned words.
    fn words(&self, offset: usize, len: usize) -> Result<*mut u8, RangeError> {
        if !offset.is_multiple_of(8) {
            return Err(RangeError::Misaligned { offset, align: 8 });
        }
        if !len.is_multiple_of(8) {
            return Err(RangeError::NotWords { len });
        }
        self.range(offset, len)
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

#[cfg(unix)]
impl std::os::fd::AsFd for Region {
    /// The descriptor of the memory object, for a caller that needs to hand it on by other means.
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(&*self.inner.object.0)
    }
}

#[cfg(windows)]
impl std::os::windows::io::AsHandle for Region {
    /// The handle of the section.
    fn as_handle(&self) -> std::os::windows::io::BorrowedHandle<'_> {
        std::os::windows::io::AsHandle::as_handle(&*self.inner.object.0)
    }
}

macro_rules! shared_cell {
    ($name:ident, $atomic:ty, $what:literal) => {
        #[doc = concat!("A ", $what, " atomic in a [`Region`]: dereferences to [`", stringify!($atomic), "`].")]
        ///
        /// An owning pointer to one cell, as an `Arc` of the atomic would be: it keeps the mapping
        /// alive, so the cell is valid for as long as the pointer or a clone of it exists, and it
        /// dereferences to the atomic (the `Deref` is the smart pointer's, with the cell as its
        /// only target).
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

#[cfg(all(test, unix))]
mod tests {
    use std::os::fd::{AsFd, AsRawFd};

    use super::*;

    const FORMAT: Format = Format {
        magic: *b"hostile!",
        version: 3,
        layout: 0x55,
    };

    /// A fixed-seed xorshift: the test needs numbers that are not the ones it expects.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    /// The owned form makes the checks `open` makes, and leaves the descriptor close-on-exec.
    #[test]
    fn an_owned_handle_is_checked_and_becomes_close_on_exec() {
        use rustix::io::{FdFlags, fcntl_getfd, fcntl_setfd};

        let region = Region::create(100, &FORMAT).unwrap();
        let owned = region.try_clone_to_owned().unwrap();
        assert!(fcntl_getfd(&owned).unwrap().contains(FdFlags::CLOEXEC));
        // As a descriptor received without `MSG_CMSG_CLOEXEC` is.
        fcntl_setfd(&owned, FdFlags::empty()).unwrap();
        let opened = Region::open_owned(owned, &FORMAT).unwrap();
        assert!(fcntl_getfd(&opened).unwrap().contains(FdFlags::CLOEXEC));
        opened.atomic_u64(0).unwrap().store(7, Ordering::Relaxed);
        assert_eq!(region.atomic_u64(0).unwrap().load(Ordering::Relaxed), 7);

        let other = Format {
            version: 4,
            ..FORMAT
        };
        assert!(matches!(
            Region::open_owned(region.try_clone_to_owned().unwrap(), &other),
            Err(OpenError::Version { ours: 4, theirs: 3 })
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_owned_object_that_is_not_sealed_is_refused() {
        use rustix::fs::{MemfdFlags, ftruncate, memfd_create};
        let fd = memfd_create("tutti-ipc-test", MemfdFlags::CLOEXEC).unwrap();
        ftruncate(&fd, 4096).unwrap();
        assert!(matches!(
            Region::open_owned(fd, &FORMAT),
            Err(OpenError::NotSealed)
        ));
    }

    fn open_again(region: &Region) -> Result<Region, OpenError> {
        Region::open(Handle::new(region.as_fd().as_raw_fd() as u64), &FORMAT)
    }

    /// A peer that scribbles the header: every field read from the other side is checked, and a
    /// bad one is a named error, never a panic or a mapping longer than the object.
    #[test]
    fn a_scribbled_header_is_refused_by_name_or_bounded() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let region = Region::create(100, &FORMAT).unwrap();
        let mapping = &region.inner.mapping;
        let object_len = mapping.len();
        for _ in 0..200 {
            let junk = rng.next();
            header_u64(mapping, MAGIC_AT).store(junk, Ordering::Relaxed);
            if junk != u64::from_ne_bytes(FORMAT.magic) {
                assert!(matches!(open_again(&region), Err(OpenError::BadMagic)));
            }
            header_u64(mapping, MAGIC_AT)
                .store(u64::from_ne_bytes(FORMAT.magic), Ordering::Relaxed);

            let version = (rng.next() as u32) | 4;
            header_u32(mapping, VERSION_AT).store(version, Ordering::Relaxed);
            assert!(matches!(
                open_again(&region),
                Err(OpenError::Version { ours: 3, theirs }) if theirs == version
            ));
            header_u32(mapping, VERSION_AT).store(3, Ordering::Relaxed);

            let layout = rng.next() | 0x100;
            header_u64(mapping, LAYOUT_AT).store(layout, Ordering::Relaxed);
            assert!(matches!(open_again(&region), Err(OpenError::Layout { .. })));
            header_u64(mapping, LAYOUT_AT).store(0x55, Ordering::Relaxed);

            let len = rng.next();
            header_u64(mapping, LEN_AT).store(len, Ordering::Relaxed);
            match open_again(&region) {
                Ok(opened) => {
                    assert!(opened.len() as u64 == len && len as usize + HEADER <= object_len)
                }
                Err(OpenError::TooSmall { actual, .. }) => assert_eq!(actual, object_len),
                Err(other) => panic!("{other:?}"),
            }
            header_u64(mapping, LEN_AT).store(100, Ordering::Relaxed);
        }
        assert!(open_again(&region).is_ok(), "the restored header opens");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_object_shorter_than_a_header_is_too_small() {
        use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, ftruncate, memfd_create};
        let fd = memfd_create(
            "tutti-ipc-test",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .unwrap();
        ftruncate(&fd, 8).unwrap();
        fcntl_add_seals(&fd, SealFlags::SHRINK | SealFlags::GROW).unwrap();
        assert!(matches!(
            Region::open(Handle::new(fd.as_raw_fd() as u64), &FORMAT),
            Err(OpenError::TooSmall {
                needed: HEADER,
                actual: 8
            })
        ));
    }
}
