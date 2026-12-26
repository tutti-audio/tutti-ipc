use std::io;
use std::os::windows::io::OwnedHandle;

use crate::handle::Handle;
use crate::sys;

/// Takes a Windows handle that a parent gave this process.
///
/// Use it in the child, for an object that another crate opens, such as an event. The parent shares
/// it with [`Share::from_handle_to_take`](crate::Share::from_handle_to_take). After this call the
/// handle is this process's own, and no child of it inherits it.
///
/// # Errors
///
/// Returns an error of kind [`InvalidInput`](io::ErrorKind::InvalidInput) if `handle` is not an
/// open, inheritable handle: none was given at that number, or it was taken already.
///
/// # Platform-specific behavior
///
/// This exists on Windows only. It reads the handle's flags (`GetHandleInformation`) and clears the
/// inherit flag (`SetHandleInformation`).
///
/// # Examples
///
/// The child takes the handle whose number the parent sent:
///
/// ```no_run
/// # #[cfg(windows)]
/// # fn demo(line: &str) -> Result<(), Box<dyn std::error::Error>> {
/// use tutti_ipc_shm::{Handle, take_inherited};
///
/// let event = take_inherited(line.trim().parse::<Handle>()?)?;
/// # Ok(())
/// # }
/// ```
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
