use std::fmt;
use std::process::Child;

use crate::error::ShareError;
use crate::handle::Handle;
use crate::sys;

/// An object on its way to a child process: made by `share_with` before the spawn, finished by
/// [`handle`](Share::handle) after it.
///
/// - Unix: `share_with` makes the child inherit the descriptor at the same number (a `pre_exec`
///   step on the `Command`); `handle` returns that number.
/// - Windows: nothing is inherited, so no other child of the process ever sees the object.
///   `handle` duplicates the object into the spawned child's process (`DuplicateHandle`) and returns
///   the value it has there.
///
/// What the child gets is inheritable, which marks it as not opened yet: open it before the child
/// starts any process of its own.
///
/// Either way the child gets the number only when the parent sends it (as a line on the child's
/// standard input, a message on a channel the two already share), and it opens the object from it.
/// A `Share` keeps a duplicate of the object's handle open until it is finished or dropped, so the
/// number stays valid for the spawn; finish it after the spawn and nothing of it is left here,
/// however long the `Command` lives.
#[must_use = "a Share has no effect until `handle` is called after the spawn"]
pub struct Share(sys::Share);

impl Share {
    pub(crate) fn new(share: sys::Share) -> Share {
        Share(share)
    }

    /// A share of the Windows handle `handle`, for an object another crate owns (an event, a
    /// pipe). The child's copy is not inheritable.
    #[cfg(windows)]
    pub fn from_handle(handle: std::os::windows::io::OwnedHandle) -> Share {
        Share(sys::Share::new(handle, false))
    }

    /// As [`from_handle`](Share::from_handle), for a child that takes its copy with
    /// [`take_inherited`](crate::take_inherited): the copy is inheritable until it is taken.
    #[cfg(windows)]
    pub fn from_handle_to_take(handle: std::os::windows::io::OwnedHandle) -> Share {
        Share(sys::Share::new(handle, true))
    }

    /// Gives the spawned `child` the object and returns the number to send it.
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to duplicate the handle into the
    /// child, for example because it has already exited.
    pub fn handle(self, child: &Child) -> Result<Handle, ShareError> {
        Ok(Handle::new(self.0.handle(child)?))
    }
}

impl fmt::Debug for Share {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share").finish_non_exhaustive()
    }
}
