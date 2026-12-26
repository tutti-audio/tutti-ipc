use std::fmt;
use std::str::FromStr;

/// A handle, written as a number, to tell a child process about it.
///
/// A *handle* is the system's token for an open object: a file descriptor on Unix, a `HANDLE` on
/// Windows. A parent sends the number as an argument, a line of text or a message, and the child
/// opens the object from it.
///
/// The number means something only in the child it was made for.
/// [`Share::handle`](crate::Share::handle) returns it, and [`Region::open`](crate::Region::open)
/// takes it.
///
/// # Examples
///
/// It is written as a decimal number and read back with [`str::parse`]:
///
/// ```
/// use tutti_ipc_shm::Handle;
///
/// let handle = Handle::new(17);
/// assert_eq!(handle.to_string(), "17");
/// assert_eq!("17".parse(), Ok(handle));
/// assert!("seventeen".parse::<Handle>().is_err());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Handle(u64);

impl Handle {
    /// Creates a handle from the number `raw`.
    ///
    /// See [`Handle`] for an example.
    #[must_use]
    pub const fn new(raw: u64) -> Handle {
        Handle(raw)
    }

    /// Returns the number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for Handle {
    type Err = std::num::ParseIntError;

    fn from_str(s: &str) -> Result<Handle, Self::Err> {
        s.parse().map(Handle)
    }
}

#[cfg(test)]
mod tests {
    use super::Handle;

    #[test]
    fn text_round_trips() {
        assert_eq!("17".parse(), Ok(Handle::new(17)));
        assert_eq!(Handle::new(17).to_string(), "17");
        assert!("x".parse::<Handle>().is_err());
        assert!("".parse::<Handle>().is_err());
        assert!("-".parse::<Handle>().is_err());
    }
}
