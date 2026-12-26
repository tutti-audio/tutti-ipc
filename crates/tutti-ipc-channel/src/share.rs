use std::fmt;
use std::process::{Child, Command};
use std::str::FromStr;

use tutti_ipc_shm::{Handle, ShareError};

use crate::error::ParseHandlesError;
use crate::sys;

/// The child's end of a [`channel`](crate::channel), not yet given to a child.
///
/// Dropping it disconnects the parent's sender and receiver. See
/// [`share_with`](ChildEnd::share_with) for an example.
#[derive(Debug)]
#[must_use = "a ChildEnd does nothing until it is shared with a child"]
pub struct ChildEnd(pub(crate) sys::ChildEnd);

impl ChildEnd {
    /// Prepares `command` so that the child it starts receives this end.
    ///
    /// Returns a [`Share`]. Call [`Share::handles`] once the child is started.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::process::Command;
    /// use tutti_ipc_channel::channel;
    ///
    /// let (sender, receiver, child_end) = channel(1024)?;
    /// let mut command = Command::new("my-child");
    /// let share = child_end.share_with(&mut command);
    /// let child = command.spawn()?;
    /// let handles = share.handles(&child)?; // send this to the child
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn share_with(self, command: &mut Command) -> Share {
        Share(self.0.share_with(command))
    }
}

/// An end on its way to a child: start the `Command`, then call [`handles`](Share::handles) once.
///
/// The parent keeps its copy of the child's end until this is finished or dropped. Until then, the
/// child's exit does not disconnect the channel. Start only one child with the `Command`.
///
/// # Platform-specific behavior
///
/// On Unix the child inherits two sockets at the numbers they have here. On Windows nothing is
/// inherited: `handles` duplicates two pipe handles into the child.
#[derive(Debug)]
#[must_use = "a Share has no effect until `handles` is called after the spawn"]
pub struct Share(sys::Share);

impl Share {
    /// Gives the started `child` its end, and returns the [`Handles`] to send it.
    ///
    /// Send them as a line on its standard input, say. The child passes them to
    /// [`open`](crate::open). See [`ChildEnd::share_with`] for an example.
    ///
    /// # Errors
    ///
    /// Returns [`ShareError::Io`] on Windows if the system refuses to duplicate a handle into the
    /// child, for example because the child has already exited.
    pub fn handles(self, child: &Child) -> Result<Handles, ShareError> {
        let (read, write) = self.0.handles(child)?;
        Ok(Handles { read, write })
    }
}

/// The two handle numbers a child opens its end from.
///
/// They mean something only in that child. They are written as two decimal numbers separated by
/// `:`, the one the child reads and then the one it writes, and [`str::parse`] reads them back.
///
/// # Examples
///
/// ```
/// use tutti_ipc_channel::Handles;
///
/// let handles: Handles = "12:16".parse()?;
/// assert_eq!(handles.to_string(), "12:16");
/// assert!("12".parse::<Handles>().is_err());
/// # Ok::<(), tutti_ipc_channel::ParseHandlesError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handles {
    pub(crate) read: Handle,
    pub(crate) write: Handle,
}

impl fmt::Display for Handles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.read, self.write)
    }
}

impl FromStr for Handles {
    type Err = ParseHandlesError;

    fn from_str(s: &str) -> Result<Handles, Self::Err> {
        let number = |part: &str| part.parse::<Handle>().map_err(|_| ParseHandlesError);
        let (read, write) = s.split_once(':').ok_or(ParseHandlesError)?;
        Ok(Handles {
            read: number(read)?,
            write: number(write)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Handles;

    #[test]
    fn text_round_trips() {
        assert_eq!("12:16".parse::<Handles>().unwrap().to_string(), "12:16");
        for text in ["", "x", "5", "1:", ":1", "1:2:3"] {
            assert!(text.parse::<Handles>().is_err(), "{text:?}");
        }
    }
}
