//! The word in the region is all a notification needs.

use std::io;

use tutti_ipc_shm::{Handle, OwnedHandle, Share};

pub(crate) fn share(_event: &OwnedHandle) -> io::Result<Option<Share>> {
    Ok(None)
}

pub(crate) fn take(_handle: Option<Handle>) -> io::Result<Option<OwnedHandle>> {
    Ok(None)
}
