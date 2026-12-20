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

/// Why [`Notifier::share`](crate::Notifier::share) or [`Listener::share`](crate::Listener::share) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// Windows: the system refused to duplicate the event.
    #[error("sharing the notification's operating system object failed")]
    Io(#[from] io::Error),
}
