//! A region in one process: header checks, ranges, cells and copies.

use std::sync::atomic::Ordering;

use tutti_ipc_shm::{Format, Handle, OpenError, RangeError, Region};

const FORMAT: Format = Format {
    magic: *b"testreg!",
    version: 1,
    layout: 0xfeed,
};

/// A handle for this process's own region: what a child would be given, valid here too.
fn own_handle(region: &Region) -> Handle {
    #[cfg(unix)]
    {
        use std::os::fd::{AsFd, AsRawFd};
        Handle::new(region.as_fd().as_raw_fd() as u64)
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::{AsHandle, AsRawHandle};
        Handle::new(region.as_handle().as_raw_handle() as usize as u64)
    }
}

#[test]
fn a_new_region_is_zeroed_and_has_the_requested_length() {
    let region = Region::create(1000, &FORMAT).unwrap();
    assert_eq!(region.len(), 1000);
    assert!(!region.is_empty());
    let mut bytes = [0xff; 1000];
    region.read(0, &mut bytes).unwrap();
    assert_eq!(bytes, [0; 1000]);
}

#[test]
fn an_opened_region_is_the_same_memory() {
    let parent = Region::create(64, &FORMAT).unwrap();
    let child = Region::open(own_handle(&parent), &FORMAT).unwrap();
    assert_eq!(child.len(), 64);
    parent
        .atomic_u64(16)
        .unwrap()
        .store(0x0102_0304_0506_0708, Ordering::Release);
    assert_eq!(
        child.atomic_u64(16).unwrap().load(Ordering::Acquire),
        0x0102_0304_0506_0708
    );
    child.write(8, b"hello!!!").unwrap();
    let mut got = [0; 8];
    parent.read(8, &mut got).unwrap();
    assert_eq!(&got, b"hello!!!");
}

#[test]
fn the_header_is_checked_in_order_magic_version_layout() {
    let region = Region::create(64, &FORMAT).unwrap();
    let handle = own_handle(&region);
    let open = |format: Format| Region::open(handle, &format).unwrap_err();
    assert!(matches!(
        open(Format {
            magic: *b"otherreg",
            ..FORMAT
        }),
        OpenError::BadMagic
    ));
    assert!(matches!(
        open(Format {
            version: 2,
            ..FORMAT
        }),
        OpenError::Version { ours: 2, theirs: 1 }
    ));
    assert!(matches!(
        open(Format {
            layout: 7,
            ..FORMAT
        }),
        OpenError::Layout {
            ours: 7,
            theirs: 0xfeed
        }
    ));
}

#[test]
fn a_handle_that_names_nothing_is_refused() {
    assert!(matches!(
        Region::open(Handle::new(u64::from(u32::MAX) + 1), &FORMAT),
        Err(OpenError::BadHandle(_)) | Err(OpenError::Io(_))
    ));
}

#[test]
fn ranges_and_alignment_are_checked() {
    let region = Region::create(32, &FORMAT).unwrap();
    assert!(region.atomic_u32(28).is_ok());
    assert_eq!(
        region.atomic_u32(32).unwrap_err(),
        RangeError::OutOfRange {
            offset: 32,
            len: 4,
            region: 32
        }
    );
    assert_eq!(
        region.atomic_u64(4).unwrap_err(),
        RangeError::Misaligned {
            offset: 4,
            align: 8
        }
    );
    assert_eq!(
        region.atomic_u32(2).unwrap_err(),
        RangeError::Misaligned {
            offset: 2,
            align: 4
        }
    );
    assert_eq!(
        region.read(24, &mut [0; 16]).unwrap_err(),
        RangeError::OutOfRange {
            offset: 24,
            len: 16,
            region: 32
        }
    );
    assert!(region.write(usize::MAX - 7, &[0; 8]).is_err());
    assert!(
        region.read(32, &mut []).is_ok(),
        "an empty range at the end is inside"
    );
}

#[test]
fn copies_are_whole_aligned_words() {
    let region = Region::create(64, &FORMAT).unwrap();
    assert_eq!(
        region.read(4, &mut [0; 8]).unwrap_err(),
        RangeError::Misaligned {
            offset: 4,
            align: 8
        }
    );
    assert_eq!(
        region.write(0, &[0; 5]).unwrap_err(),
        RangeError::NotWords { len: 5 }
    );
    for words in 0..8usize {
        for offset in (0..=64 - words * 8).step_by(8) {
            let data: Vec<u8> = (0..words * 8).map(|i| (i * 7 + offset) as u8 | 1).collect();
            region.write(0, &[0; 64]).unwrap();
            region.write(offset, &data).unwrap();
            let mut got = vec![0; data.len()];
            region.read(offset, &mut got).unwrap();
            assert_eq!(got, data, "offset {offset} words {words}");
            let mut all = [0; 64];
            region.read(0, &mut all).unwrap();
            assert!(all[..offset].iter().all(|b| *b == 0), "nothing before");
            assert!(
                all[offset + data.len()..].iter().all(|b| *b == 0),
                "nothing after"
            );
        }
    }
}

#[test]
fn a_cell_keeps_the_mapping_alive() {
    let cell = {
        let region = Region::create(16, &FORMAT).unwrap();
        region.atomic_u32(4).unwrap()
    };
    cell.store(9, Ordering::Relaxed);
    assert_eq!(cell.load(Ordering::Relaxed), 9);
}
