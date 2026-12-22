use std::fmt;
use std::process::{Child, Command};
use std::str::FromStr;

use tutti_ipc_shm::{Handle, ShareError};

use crate::error::ParseHandlesError;
use crate::sys;

/// The child's end of a [`channel`](crate::channel), not yet given to a child.
///
/// Dropping it disconnects the parent's ends.
#[derive(Debug)]
#[must_use = "a ChildEnd does nothing until it is shared with a child"]
pub struct ChildEnd(pub(crate) sys::ChildEnd);

impl ChildEnd {
    /// Arranges for the child that `command` spawns to receive this end, and returns the
    /// [`Share`] to finish after the spawn.
    pub fn share_with(self, command: &mut Command) -> Share {
        Share(self.0.share_with(command))
    }
}

/// An end on its way to a child: spawn the `Command`, then call [`handles`](Share::handles) once.
///
/// - Unix: the child inherits one socket at the number it has here.
/// - Windows: nothing is inherited; `handles` duplicates two pipe handles into the child.
///
/// The parent keeps its copy of the child's end until this is finished or dropped, so until then
/// the child's exit does not disconnect the channel. Spawn one child with the `Command`.
#[derive(Debug)]
#[must_use = "a Share has no effect until `handles` is called after the spawn"]
pub struct Share(sys::Share);

impl Share {
    /// Gives the spawned `child` its end and returns the [`Handles`] to send it (as a line on its
    /// standard input, say) for [`open`](crate::open).
    ///
    /// # Errors
    ///
    /// [`ShareError::Io`] on Windows when the system refuses to duplicate a handle into the child,
    /// for example because it has already exited.
    pub fn handles(self, child: &Child) -> Result<Handles, ShareError> {
        let (first, second) = self.0.handles(child)?;
        Ok(Handles { first, second })
    }
}

/// The numbers of the handles a child opens its end from, meaningful only in that child.
///
/// Displays as a decimal number (Unix) or two separated by `:` (Windows: the one the child reads,
/// then the one it writes); [`FromStr`] reads it back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handles {
    pub(crate) first: Handle,
    pub(crate) second: Option<Handle>,
}

impl fmt::Display for Handles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.first.fmt(f)?;
        if let Some(second) = self.second {
            write!(f, ":{second}")?;
        }
        Ok(())
    }
}

impl FromStr for Handles {
    type Err = ParseHandlesError;

    fn from_str(s: &str) -> Result<Handles, Self::Err> {
        let number = |part: &str| part.parse::<Handle>().map_err(|_| ParseHandlesError);
        let (first, second) = match s.split_once(':') {
            Some((first, second)) => (first, Some(number(second)?)),
            None => (s, None),
        };
        Ok(Handles {
            first: number(first)?,
            second,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Handles;

    #[test]
    fn text_round_trips() {
        for text in ["5", "12:16"] {
            assert_eq!(text.parse::<Handles>().unwrap().to_string(), text);
        }
        for text in ["", "x", "1:", ":1", "1:2:3"] {
            assert!(text.parse::<Handles>().is_err(), "{text:?}");
        }
    }
}
