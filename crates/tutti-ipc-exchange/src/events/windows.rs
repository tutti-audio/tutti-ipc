//! A notification has an event, duplicated into the child's process.

use std::io;

use tutti_ipc_shm::{Handle, OwnedHandle, Share, take_inherited};

/// A share of a duplicate of `event`, which the child takes.
pub(crate) fn share(event: &OwnedHandle) -> io::Result<Option<Share>> {
    Ok(Some(Share::from_handle_to_take(event.try_clone()?)))
}

/// The event the parent gave this process at `handle`, which is this process's own from here on.
pub(crate) fn take(handle: Option<Handle>) -> io::Result<Option<OwnedHandle>> {
    handle.map(take_inherited).transpose()
}
