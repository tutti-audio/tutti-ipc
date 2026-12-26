use std::fmt;
use std::process::Child;

use crate::error::ShareError;
use crate::handle::Handle;
use crate::sys;

/// An object on its way to a child process.
///
/// `share_with` makes one before the child is started, and [`handle`](Share::handle) finishes it
/// afterwards. `handle` returns the number to send the child, for example as a line on its standard
/// input. See [`RegionHandle`](crate::RegionHandle) for an example.
///
/// The object in the child is marked as not opened yet. The child should open it before it starts
/// any process of its own.
///
/// A `Share` keeps a duplicate of the object's handle open until it is finished or dropped, so the
/// number stays valid for the start of the child. Once it is finished, nothing of it is left here,
/// however long the `Command` lives.
///
/// # Platform-specific behavior
///
/// On Unix, `share_with` adds a `pre_exec` step to the `Command`. That step clears the
/// close-on-exec flag (`fcntl`), so the child inherits the file descriptor at the same number.
///
/// On Windows nothing is inherited, so no other child of this process ever sees the object.
/// `handle` duplicates it into the one child (`DuplicateHandle`) and returns the value it has
/// there.
#[must_use = "a Share has no effect until `handle` is called after the spawn"]
pub struct Share(sys::Share);

impl Share {
    pub(crate) fn new(share: sys::Share) -> Share {
        Share(share)
    }

    /// Creates a share of a Windows handle that another crate owns, such as a pipe.
    ///
    /// The child's copy is not inheritable. Call [`handle`](Share::handle) once the child is
    /// started.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[cfg(windows)]
    /// # fn demo(pipe: std::os::windows::io::OwnedHandle) -> Result<(), Box<dyn std::error::Error>> {
    /// use std::process::Command;
    /// use tutti_ipc_shm::Share;
    ///
    /// let share = Share::from_handle(pipe);
    /// let child = Command::new("my-child").spawn()?;
    /// let number = share.handle(&child)?; // send this to the child
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(windows)]
    pub fn from_handle(handle: std::os::windows::io::OwnedHandle) -> Share {
        Share(sys::Share::new(handle, false))
    }

    /// Creates a share for a handle the child takes with [`take_inherited`](crate::take_inherited).
    ///
    /// As [`from_handle`](Share::from_handle), but the child's copy is inheritable until it is
    /// taken. See [`take_inherited`](crate::take_inherited) for an example.
    #[cfg(windows)]
    pub fn from_handle_to_take(handle: std::os::windows::io::OwnedHandle) -> Share {
        Share(sys::Share::new(handle, true))
    }

    /// Gives the started `child` the object, and returns the number to send it.
    ///
    /// See [`RegionHandle`](crate::RegionHandle) for an example.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError::Io`] on Windows if the system refuses to duplicate the handle into the
    /// child, for example because the child has already exited.
    pub fn handle(self, child: &Child) -> Result<Handle, ShareError> {
        Ok(Handle::new(self.0.handle(child)?))
    }
}

impl fmt::Debug for Share {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share").finish_non_exhaustive()
    }
}
