use std::io;

/// The error returned by [`channel`](crate::channel).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The system refused to create the event that wakes the listener.
    ///
    /// This happens on Windows only. Linux and macOS need nothing beyond the word.
    #[error("creating the notification's operating system object failed")]
    Io(#[from] io::Error),
}

/// The error returned by [`Notifier::open`](crate::Notifier::open),
/// [`Listener::open`](crate::Listener::open) and their `open_owned` forms.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenError {
    /// On Windows, the handle is missing or is not an event this process may use.
    #[error("opening the notification's operating system object failed")]
    Io(#[from] io::Error),
}

/// The error returned when an end cannot be given to a child process.
///
/// See [`Notifier::share`](crate::Notifier::share).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShareError {
    /// On Windows, the system refused to duplicate the event.
    #[error("sharing the notification's operating system object failed")]
    Io(#[from] io::Error),
}
