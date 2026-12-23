//! A region's pages are mapped by the time it is created or opened. Linux, whose
//! `/proc/self/pagemap` says which pages of this process's mappings are present.
#![cfg(target_os = "linux")]

use std::fs::File;
use std::os::unix::fs::FileExt;

use tutti_ipc_shm::{Format, Region};

const FORMAT: Format = Format {
    magic: *b"resident",
    version: 1,
    layout: 0,
};

/// Far more pages than the system maps around one that is touched.
const PAGES: usize = 512;

/// How many of the region's `PAGES` whole pages are present in this mapping of it.
fn present(region: &Region) -> usize {
    let page = rustix::param::page_size();
    let cell = region.atomic_u64(0).unwrap();
    // The payload starts within the mapping's first page.
    let first = (&raw const *cell).addr() / page;
    let pagemap = File::open("/proc/self/pagemap").unwrap();
    let mut entries = vec![0; PAGES * 8];
    pagemap
        .read_exact_at(&mut entries, first as u64 * 8)
        .unwrap();
    entries
        .as_chunks::<8>()
        .0
        .iter()
        .filter(|entry| u64::from_ne_bytes(**entry) >> 63 == 1)
        .count()
}

#[test]
fn every_page_is_present_after_create_and_after_open() {
    let len = PAGES * rustix::param::page_size();
    let (region, handle) = Region::create(len, &FORMAT).unwrap();
    assert_eq!(present(&region), PAGES, "created");
    // A second mapping of the same memory, whose pages are its own to fault.
    let opened = Region::open_owned(handle.into(), &FORMAT).unwrap();
    assert_eq!(present(&opened), PAGES, "opened");
}
