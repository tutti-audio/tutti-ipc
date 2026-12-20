use std::fmt;
use std::str::FromStr;

/// The number of an OS handle a child holds, as text for an argument, a line on its standard input
/// or a message.
///
/// Unix: a file descriptor number. Windows: a `HANDLE` value in the child's own handle table. The
/// number means something only in the child it was made for; [`Share::handle`](crate::Share::handle)
/// returns it and [`Region::open`](crate::Region::open) takes it.
///
/// Displays as a decimal number; [`FromStr`] reads it back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Handle(u64);

impl Handle {
    /// Names the handle with the number `raw`.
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
