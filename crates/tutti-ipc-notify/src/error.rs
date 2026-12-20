use std::io;

/// Why [`channel`](crate::channel) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// Windows: the system refused to create the event the notifier wakes through. Linux and macOS
    /// need nothing beyond the word and never fail here.
    #[error("creating the notification's operating system object failed")]
    Io(#[from] io::Error),
}

/// Why [`Notifier::open`](crate::Notifier::open) or [`Listener::open`](crate::Listener::open) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// Windows: the handle is empty or does not name an event this process may use.
    #[error("opening the notification's operating system object failed")]
    Io(#[from] io::Error),
}

/// Why [`Notifier::share_with`](crate::Notifier::share_with) or [`Listener::share_with`](crate::Listener::share_with) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// Windows: the system refused to mark the event inheritable.
    #[error("making the notification's operating system object inheritable failed")]
    Io(#[from] io::Error),
}
