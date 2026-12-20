use std::fmt;
use std::str::FromStr;

/// The number of an OS handle a child inherited, as text for an argument or a variable.
///
/// Unix: a file descriptor number. Windows: a `HANDLE` value. The number means something only
/// in the child that inherited the handle; [`Region::share_with`](crate::Region::share_with)
/// returns it and [`Region::open`](crate::Region::open) takes it.
///
/// Displays as a decimal number, or `-` for [`Handle::EMPTY`]; [`FromStr`] reads both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Handle(Option<u64>);

impl Handle {
    /// No handle: what an object that needs none shares (a notifier or listener on Linux and macOS).
    pub const EMPTY: Handle = Handle(None);

    /// Names the handle with the number `raw`.
    #[must_use]
    pub const fn new(raw: u64) -> Handle {
        Handle(Some(raw))
    }

    /// Returns the number, or `None` for [`Handle::EMPTY`].
    #[must_use]
    pub const fn get(self) -> Option<u64> {
        self.0
    }

    /// Returns `true` for [`Handle::EMPTY`].
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0.is_none()
    }
}

impl fmt::Display for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(raw) => raw.fmt(f),
            None => f.write_str("-"),
        }
    }
}

impl FromStr for Handle {
    type Err = std::num::ParseIntError;

    fn from_str(s: &str) -> Result<Handle, Self::Err> {
        if s == "-" {
            return Ok(Handle::EMPTY);
        }
        s.parse().map(Handle::new)
    }
}

#[cfg(test)]
mod tests {
    use super::Handle;

    #[test]
    fn text_round_trips() {
        assert_eq!("17".parse(), Ok(Handle::new(17)));
        assert_eq!(Handle::new(17).to_string(), "17");
        assert_eq!("-".parse(), Ok(Handle::EMPTY));
        assert_eq!(Handle::EMPTY.to_string(), "-");
        assert!("x".parse::<Handle>().is_err());
        assert!("".parse::<Handle>().is_err());
    }
}
