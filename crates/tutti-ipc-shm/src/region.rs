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

/// The label of a region, which both sides must agree on.
///
/// The creator writes it at the start of the memory, and whoever opens the region compares it with
/// its own. So memory made by other code, by another version of this code, or arranged differently
/// is refused before any byte of your data is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Format {
    /// Eight bytes that name what the region is for.
    pub magic: [u8; 8],
    /// The version of your layout. Raise it when the bytes in the region change meaning.
    pub version: u32,
    /// A number that describes what you put in the region.
    ///
    /// It may be a hash, or the sizes the data was arranged with, packed into one number. Two
    /// programs that arranged the data differently then differ here.
    pub layout: u64,
}

struct Inner {
    mapping: sys::Mapping,
    /// Payload bytes.
    len: usize,
}

/// A block of memory that two processes can both read and write.
///
/// [`create`](Region::create) returns the region together with a [`RegionHandle`]. The handle is
/// what you give to the other process, which opens its own `Region` from it. The memory has no
/// name, so only a handle reaches it.
///
/// Offsets count from the start of your data; the header in front of it cannot be reached. The data
/// is zeroed at creation and starts at an address that is a multiple of 64.
///
/// A clone refers to the same memory. The memory stays mapped until the last clone, and the last
/// number taken from it, are dropped.
///
/// # Examples
///
/// Write on one side and read on the other. Both are in one process here:
///
/// ```
/// use tutti_ipc_shm::{Format, Region};
/// use std::sync::atomic::Ordering;
///
/// let format = Format { magic: *b"example!", version: 1, layout: 0 };
/// let (region, handle) = Region::create(64, &format)?;
/// // Opened here as another process would open what it was sent.
/// let other = Region::open_owned(handle.into(), &format)?;
/// region.atomic_u64(8)?.store(7, Ordering::Release);
/// let mut bytes = [0; 8];
/// other.read(8, &mut bytes)?;
/// assert_eq!(u64::from_ne_bytes(bytes), 7);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Reading what another process writes
///
/// The other process may write at any moment, so there is no `&[u8]` or `&mut [u8]` to the
/// contents. [`atomic_u32`](Region::atomic_u32) and [`atomic_u64`](Region::atomic_u64) give numbers
/// both sides can use safely. [`read`](Region::read) and [`write`](Region::write) copy bytes, in
/// words of 8 bytes, with relaxed atomic operations.
///
/// A copy made while the other side writes can hold a mix of old and new words, but it is never
/// undefined behavior. To know which copies to trust, check a counter before and after the copy, or
/// use a similar rule of your own.
///
/// # Memory
///
/// [`create`](Region::create) and the `open` methods touch every page before they return, so a
/// later first access takes no page fault. This puts the whole region in physical memory at once.
/// The pages are not locked, so a system short of memory may still page them out.
///
/// A mapped region keeps no file descriptor or `HANDLE` open. The memory lives as long as some
/// process maps it or holds a handle to it. A process with many regions runs out of address space
/// long before it runs out of descriptors.
///
/// # Platform-specific behavior
///
/// * Linux: the memory is a `memfd` (`memfd_create`), sealed against shrinking and growing (`fcntl`
///   with `F_ADD_SEALS`). No other process can then cause a `SIGBUS` by resizing it, and
///   [`open`](Region::open) refuses an unsealed one. It is mapped with `mmap` and `MAP_POPULATE`.
/// * macOS 15 and later: a POSIX shared memory object (`shm_open`), whose name is removed at once
///   (`shm_unlink`) and whose size is set once (`ftruncate`). It cannot be sealed. A second
///   `ftruncate` of such an object is refused with `EINVAL`, so the size another process sees
///   cannot change.
/// * Windows: an unnamed section backed by the page file (`CreateFileMappingW`), which cannot
///   shrink. It is mapped with `MapViewOfFile`. A child inherits nothing when it is started:
///   [`Share::handle`] duplicates the handle into the one child it is for.
// The `macos_truncate` test checks what the docs say about `ftruncate` on macOS.
#[derive(Clone)]
pub struct Region {
    inner: Arc<Inner>,
}

/// The handle of a region's memory, to give to another process.
///
/// It owns a file descriptor on Unix and a section `HANDLE` on Windows, and dropping it closes
/// that. Regions that are already open, here or elsewhere, do not need it.
///
/// To send the handle itself to a process, convert it with `OwnedHandle::from(handle)`.
///
/// # Examples
///
/// Share a region with a child that you start:
///
/// ```no_run
/// use std::process::Command;
/// use tutti_ipc_shm::{Format, Region};
///
/// let format = Format { magic: *b"example!", version: 1, layout: 0 };
/// let (region, memory) = Region::create(4096, &format)?;
///
/// let mut command = Command::new("my-child");
/// let share = memory.share_with(&mut command)?; // before the start
/// let child = command.spawn()?;
/// let number = share.handle(&child)?; // after it: send `number` to the child
/// drop(memory); // `region` stays usable
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct RegionHandle(OwnedHandle);

impl RegionHandle {
    /// Prepares `command` so that the child it starts receives the region.
    ///
    /// Returns a [`Share`]. After the child is started, [`Share::handle`] gives the number to send
    /// it, and the child passes that number to [`Region::open`].
    ///
    /// The `Share` holds a duplicate of this handle, so this one may be dropped before the child is
    /// started. See [`RegionHandle`] for an example.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError::Io`] if the system refuses.
    ///
    /// # Platform-specific behavior
    ///
    /// On Unix, the child inherits the duplicate at the same number, through a `pre_exec` step
    /// added to `command`. Every other descriptor stays close-on-exec. On Windows nothing is
    /// inherited; see [`Share`].
    pub fn share_with(&self, command: &mut Command) -> Result<Share, ShareError> {
        Ok(Share::new(sys::share_with(&self.0, command)?))
    }

    /// Returns an owned duplicate of the handle, to send to another process.
    ///
    /// The other process opens it with [`Region::open_owned`]. The duplicate is not inherited by
    /// child processes. This is the counterpart of
    /// [`BorrowedFd::try_clone_to_owned`](https://doc.rust-lang.org/std/os/fd/struct.BorrowedFd.html#method.try_clone_to_owned).
    ///
    /// # Errors
    ///
    /// Returns the system's error if it cannot duplicate the handle.
    pub fn try_clone_to_owned(&self) -> io::Result<OwnedHandle> {
        self.0.try_clone()
    }
}

impl From<RegionHandle> for OwnedHandle {
    fn from(handle: RegionHandle) -> OwnedHandle {
        handle.0
    }
}

impl fmt::Debug for Region {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Region")
            .field("len", &self.inner.len)
            .finish_non_exhaustive()
    }
}

impl Region {
    /// Creates a region of `len` bytes, all zero, labelled with `format`.
    ///
    /// Returns the region, ready to use in this process, and the handle to give to another.
    ///
    /// The magic is stored last, with release ordering. A process that reads the magic therefore
    /// sees the rest of the header too.
    ///
    /// # Errors
    ///
    /// * [`CreateError::TooLarge`] if `len` plus the header overflows.
    /// * [`CreateError::Io`] if the system refuses the memory or its mapping.
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let (region, handle) = Region::create(100, &format)?;
    /// assert_eq!(region.len(), 100);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn create(len: usize, format: &Format) -> Result<(Region, RegionHandle), CreateError> {
        let size = len
            .checked_add(HEADER)
            .ok_or(CreateError::TooLarge { len })?;
        let (object, mapping) = sys::create_object(size)?;
        debug_assert!(mapping.len() >= size);
        header_u32(&mapping, VERSION_AT).store(format.version, Ordering::Relaxed);
        header_u64(&mapping, LAYOUT_AT).store(format.layout, Ordering::Relaxed);
        header_u64(&mapping, LEN_AT).store(len as u64, Ordering::Relaxed);
        header_u64(&mapping, MAGIC_AT).store(u64::from_ne_bytes(format.magic), Ordering::Release);
        let region = Region {
            inner: Arc::new(Inner { mapping, len }),
        };
        Ok((region, RegionHandle(object)))
    }

    /// Opens, in a child process, the region its parent shared.
    ///
    /// `handle` is the number that [`Share::handle`] returned to the parent. The header is compared
    /// with `format`, and the object's size with the header, before any byte of your data is used.
    ///
    /// A successful call closes the handle, and the number then names nothing. A refused handle is
    /// left as it was.
    ///
    /// Only a handle that was given to this process and not opened yet is accepted. On Unix that is
    /// a descriptor without close-on-exec, on Windows an inheritable handle, as [`Share`] makes
    /// them. No handle this process opened itself looks like that.
    ///
    /// # Errors
    ///
    /// * [`OpenError::BadMagic`], [`OpenError::Version`] or [`OpenError::Layout`] if the header is
    ///   not `format`.
    /// * [`OpenError::TooSmall`] if the object is shorter than its header says.
    /// * [`OpenError::NotSealed`] on Linux if the object can still change size.
    /// * [`OpenError::BadHandle`] or [`OpenError::Io`] if `handle` is not an inherited object that
    ///   can be mapped.
    ///
    /// # Examples
    ///
    /// The child reads the number its parent wrote on its standard input:
    ///
    /// ```no_run
    /// use tutti_ipc_shm::{Format, Handle, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let mut line = String::new();
    /// std::io::stdin().read_line(&mut line)?;
    /// let region = Region::open(line.trim().parse::<Handle>()?, &format)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open(handle: Handle, format: &Format) -> Result<Region, OpenError> {
        let inherited = sys::Inherited::new(handle.get()).map_err(refused)?;
        let region = Region::checked(sys::map_object(inherited.borrow()), format)?;
        // Closed here; a handle the system will not give up stays, and the region is open all the
        // same.
        drop(inherited.take());
        Ok(region)
    }

    /// Opens a region from a handle this process owns.
    ///
    /// Use it for a handle that arrived in a message from the process that made the region. It
    /// makes the same checks as [`open`](Region::open).
    ///
    /// The handle is closed before this returns, whether the region is opened or refused.
    ///
    /// # Errors
    ///
    /// As [`open`](Region::open).
    ///
    /// # Examples
    ///
    /// A region labelled with another version is refused:
    ///
    /// ```
    /// use tutti_ipc_shm::{Format, OpenError, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let (_region, handle) = Region::create(64, &format)?;
    ///
    /// let newer = Format { version: 2, ..format };
    /// let error = Region::open_owned(handle.into(), &newer).unwrap_err();
    /// assert!(matches!(error, OpenError::Version { ours: 2, theirs: 1 }));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open_owned(handle: OwnedHandle, format: &Format) -> Result<Region, OpenError> {
        Region::checked(sys::map_owned(&handle), format)
    }

    /// Checks the header of a mapped object against `format`.
    fn checked(
        mapped: Result<sys::Mapping, sys::ObjectError>,
        format: &Format,
    ) -> Result<Region, OpenError> {
        let mapping = mapped.map_err(refused)?;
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
            inner: Arc::new(Inner { mapping, len }),
        })
    }

    /// Returns the number of bytes of data.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len
    }

    /// Returns `true` if the region has no bytes of data.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }

    /// Returns the 32-bit atomic number at `offset`.
    ///
    /// # Errors
    ///
    /// Returns a [`RangeError`] if the four bytes are not all inside the region, or if `offset` is
    /// not a multiple of 4.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::atomic::Ordering;
    /// use tutti_ipc_shm::{Format, RangeError, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let (region, _handle) = Region::create(64, &format)?;
    ///
    /// let count = region.atomic_u32(4)?;
    /// count.fetch_add(1, Ordering::Relaxed);
    /// assert_eq!(count.load(Ordering::Relaxed), 1);
    ///
    /// let refused = region.atomic_u32(2).unwrap_err();
    /// assert_eq!(refused, RangeError::Misaligned { offset: 2, align: 4 });
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn atomic_u32(&self, offset: usize) -> Result<SharedU32, RangeError> {
        let cell = self.cell::<AtomicU32>(offset)?;
        Ok(SharedU32 {
            _region: self.inner.clone(),
            cell,
        })
    }

    /// Returns the 64-bit atomic number at `offset`.
    ///
    /// # Errors
    ///
    /// Returns a [`RangeError`] if the eight bytes are not all inside the region, or if `offset` is
    /// not a multiple of 8.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::atomic::Ordering;
    /// use tutti_ipc_shm::{Format, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let (region, _handle) = Region::create(64, &format)?;
    ///
    /// region.atomic_u64(56)?.store(48_000, Ordering::Release);
    /// assert!(region.atomic_u64(64).is_err()); // past the end
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn atomic_u64(&self, offset: usize) -> Result<SharedU64, RangeError> {
        let cell = self.cell::<AtomicU64>(offset)?;
        Ok(SharedU64 {
            _region: self.inner.clone(),
            cell,
        })
    }

    /// Copies bytes from the region, starting at `offset`, into `buf`.
    ///
    /// Both `offset` and `buf.len()` are multiples of 8. For another length, copy whole words and
    /// use the part you need.
    ///
    /// The copy is made of relaxed atomic loads of 8-byte words. If the other process writes the
    /// same words meanwhile, you may get a mix of old and new ones, but never undefined behavior.
    /// Trust the bytes only under a rule that checks them, such as a counter read before and after.
    /// Every copy uses the same word size, so two copies of the same bytes never overlap at
    /// different widths.
    ///
    /// # Errors
    ///
    /// * [`RangeError::OutOfRange`] if the range is not inside the region.
    /// * [`RangeError::Misaligned`] if `offset` is not a multiple of 8.
    /// * [`RangeError::NotWords`] if `buf.len()` is not a multiple of 8.
    ///
    /// # Examples
    ///
    /// ```
    /// use tutti_ipc_shm::{Format, RangeError, Region};
    ///
    /// let format = Format { magic: *b"example!", version: 1, layout: 0 };
    /// let (region, _handle) = Region::create(16, &format)?;
    ///
    /// region.write(0, b"440 Hz!!")?;
    /// let mut bytes = [0; 8];
    /// region.read(0, &mut bytes)?;
    /// assert_eq!(&bytes, b"440 Hz!!");
    ///
    /// // Only whole words are copied.
    /// assert_eq!(region.write(0, b"440"), Err(RangeError::NotWords { len: 3 }));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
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

    /// Copies `data` into the region, starting at `offset`.
    ///
    /// Both `offset` and `data.len()` are multiples of 8. The copy is made of relaxed atomic stores
    /// of 8-byte words.
    ///
    /// A process reading the same bytes meanwhile may see a mix of old and new words. To tell it
    /// that the data is complete, store a counter afterwards with release ordering, and have it
    /// check that counter.
    ///
    /// See [`read`](Region::read) for an example.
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

fn refused(error: sys::ObjectError) -> OpenError {
    match error {
        sys::ObjectError::Io(error) => OpenError::Io(error),
        sys::ObjectError::BadHandle(raw) => OpenError::BadHandle(raw),
        sys::ObjectError::NotSealed => OpenError::NotSealed,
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
impl std::os::fd::AsFd for RegionHandle {
    /// The descriptor of the memory object, for a caller that needs to hand it on by other means.
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(&self.0)
    }
}

#[cfg(windows)]
impl std::os::windows::io::AsHandle for RegionHandle {
    /// The handle of the section.
    fn as_handle(&self) -> std::os::windows::io::BorrowedHandle<'_> {
        std::os::windows::io::AsHandle::as_handle(&self.0)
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
        // `Deref` is the smart pointer's, with the cell as its only target.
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
    use std::os::fd::{AsRawFd, BorrowedFd, IntoRawFd};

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

    /// Whether the number names an open descriptor. The tests ask about numbers far above any
    /// this process hands out by itself.
    fn is_open(raw: i32) -> bool {
        // SAFETY: the borrow only reads the descriptor's flags; a closed number fails with `EBADF`.
        rustix::io::fcntl_getfd(unsafe { BorrowedFd::borrow_raw(raw) }).is_ok()
    }

    /// A duplicate of the handle's descriptor at a number of 500 or more, as a child has it
    /// (`inherited`) or as this process opens its own.
    fn far(handle: &RegionHandle, at_least: i32, inherited: bool) -> i32 {
        use rustix::io::{FdFlags, fcntl_dupfd_cloexec, fcntl_setfd};
        let fd = fcntl_dupfd_cloexec(handle, at_least).unwrap();
        if inherited {
            fcntl_setfd(&fd, FdFlags::empty()).unwrap();
        }
        fd.into_raw_fd()
    }

    /// The owned form makes the checks `open` makes, and closes the descriptor either way.
    #[test]
    fn an_owned_handle_is_checked_and_closed() {
        use std::os::fd::{FromRawFd, OwnedFd};

        let (region, handle) = Region::create(100, &FORMAT).unwrap();
        let other = Format {
            version: 4,
            ..FORMAT
        };
        for (format, accepted) in [(&FORMAT, true), (&other, false)] {
            let raw = far(&handle, 500, false);
            // SAFETY: `far` gave up the descriptor it just made.
            let owned = unsafe { OwnedFd::from_raw_fd(raw) };
            let opened = Region::open_owned(owned, format);
            assert!(!is_open(raw), "accepted: {accepted}");
            match opened {
                Ok(opened) => {
                    assert!(accepted);
                    opened.atomic_u64(0).unwrap().store(7, Ordering::Relaxed);
                    assert_eq!(region.atomic_u64(0).unwrap().load(Ordering::Relaxed), 7);
                }
                Err(error) => assert!(
                    matches!(error, OpenError::Version { ours: 4, theirs: 3 }),
                    "{error:?}"
                ),
            }
        }
    }

    /// Only a descriptor given to this process and not opened yet is taken: the number is closed
    /// once the region is mapped, and left alone when it is refused.
    #[test]
    fn an_inherited_handle_is_closed_once_mapped_and_only_an_inherited_one_is_taken() {
        let (_region, handle) = Region::create(100, &FORMAT).unwrap();
        let open = |raw: i32, format: &Format| Region::open(Handle::new(raw as u64), format);

        let own = far(&handle, 600, false);
        assert!(matches!(open(own, &FORMAT), Err(OpenError::BadHandle(_))));
        assert!(is_open(own), "this process's own descriptor is not taken");

        let given = far(&handle, 700, true);
        let other = Format {
            version: 4,
            ..FORMAT
        };
        assert!(matches!(
            open(given, &other),
            Err(OpenError::Version { .. })
        ));
        assert!(is_open(given), "a refused descriptor is left as it was");
        let opened = open(given, &FORMAT).unwrap();
        assert!(!is_open(given), "closed once mapped");
        assert_eq!(opened.len(), 100);
        assert!(
            open(given, &FORMAT).is_err(),
            "there is nothing left to take"
        );
    }

    /// The conversion gives the handle's own descriptor, not a duplicate.
    #[test]
    fn a_handle_converts_to_the_descriptor_it_owns() {
        let (_region, handle) = Region::create(100, &FORMAT).unwrap();
        let raw = std::os::fd::AsFd::as_fd(&handle).as_raw_fd();
        assert_eq!(std::os::fd::OwnedFd::from(handle).as_raw_fd(), raw);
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

    fn open_again(handle: &RegionHandle) -> Result<Region, OpenError> {
        Region::open_owned(handle.try_clone_to_owned().unwrap(), &FORMAT)
    }

    /// A peer that scribbles the header: every field read from the other side is checked, and a
    /// bad one is a named error, never a panic or a mapping longer than the object.
    #[test]
    fn a_scribbled_header_is_refused_by_name_or_bounded() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let (region, handle) = Region::create(100, &FORMAT).unwrap();
        let mapping = &region.inner.mapping;
        let object_len = mapping.len();
        for _ in 0..200 {
            let junk = rng.next();
            header_u64(mapping, MAGIC_AT).store(junk, Ordering::Relaxed);
            if junk != u64::from_ne_bytes(FORMAT.magic) {
                assert!(matches!(open_again(&handle), Err(OpenError::BadMagic)));
            }
            header_u64(mapping, MAGIC_AT)
                .store(u64::from_ne_bytes(FORMAT.magic), Ordering::Relaxed);

            let version = (rng.next() as u32) | 4;
            header_u32(mapping, VERSION_AT).store(version, Ordering::Relaxed);
            assert!(matches!(
                open_again(&handle),
                Err(OpenError::Version { ours: 3, theirs }) if theirs == version
            ));
            header_u32(mapping, VERSION_AT).store(3, Ordering::Relaxed);

            let layout = rng.next() | 0x100;
            header_u64(mapping, LAYOUT_AT).store(layout, Ordering::Relaxed);
            assert!(matches!(open_again(&handle), Err(OpenError::Layout { .. })));
            header_u64(mapping, LAYOUT_AT).store(0x55, Ordering::Relaxed);

            let len = rng.next();
            header_u64(mapping, LEN_AT).store(len, Ordering::Relaxed);
            match open_again(&handle) {
                Ok(opened) => {
                    assert!(opened.len() as u64 == len && len as usize + HEADER <= object_len)
                }
                Err(OpenError::TooSmall { actual, .. }) => assert_eq!(actual, object_len),
                Err(other) => panic!("{other:?}"),
            }
            header_u64(mapping, LEN_AT).store(100, Ordering::Relaxed);
        }
        assert!(open_again(&handle).is_ok(), "the restored header opens");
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
            Region::open_owned(fd, &FORMAT),
            Err(OpenError::TooSmall {
                needed: HEADER,
                actual: 8
            })
        ));
    }
}
