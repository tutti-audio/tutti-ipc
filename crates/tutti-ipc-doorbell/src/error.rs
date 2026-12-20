use std::io;

/// Why [`Doorbell::create`](crate::Doorbell::create) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// Windows: the system refused to create the event the doorbell wakes through. Linux and macOS
    /// need nothing beyond the word and never fail here.
    #[error("creating the doorbell's operating system object failed")]
    Io(#[from] io::Error),
}

/// Why [`Doorbell::open`](crate::Doorbell::open) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// Windows: the handle is empty or does not name an event this process may use.
    #[error("opening the doorbell's operating system object failed")]
    Io(#[from] io::Error),
}

/// Why [`Doorbell::share_with`](crate::Doorbell::share_with) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// Windows: the system refused to mark the event inheritable.
    #[error("making the doorbell's operating system object inheritable failed")]
    Io(#[from] io::Error),
}
