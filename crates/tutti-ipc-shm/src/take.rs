use std::io;
use std::os::windows::io::OwnedHandle;

use crate::handle::Handle;
use crate::sys;

/// Takes a Windows handle a parent gave this process with
/// [`Share::from_handle_to_take`](crate::Share::from_handle_to_take), for an object another crate
/// opens (an event): the handle is this process's own from here on, and no child of it inherits it.
///
/// # Errors
///
/// When `handle` is not an open, inheritable handle: none was given at that number, or it was
/// taken already.
pub fn take_inherited(handle: Handle) -> io::Result<OwnedHandle> {
    let refused = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a handle given to this process, or taken already",
        )
    };
    sys::Inherited::new(handle.get())
        .map_err(|_| refused())?
        .take()
}
