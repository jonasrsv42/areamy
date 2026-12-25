use crate::error::Error;

/// How a thread is exiting.
#[derive(Debug)]
pub enum Done<'a> {
    /// All nodes closed, so the thread ended cleanly.
    Close,
    /// The thread failed, or it never started ([NeverStarted](crate::thread::NeverStarted)).
    Error(&'a Error),
    /// The thread panicked. We can't see the panic's message while it unwinds, but `join` returns it.
    Panic,
}

/// [`Failure`] is a [Done] that went wrong, so there is no clean close to handle.
#[derive(Debug)]
pub enum Failure<'a> {
    /// See [Done::Error].
    Error(&'a Error),
    /// See [Done::Panic].
    Panic,
}

impl<'a> Failure<'a> {
    /// [None] for a clean close.
    pub fn from_done(done: &'a Done<'a>) -> Option<Self> {
        match done {
            Done::Close => None,
            Done::Error(e) => Some(Failure::Error(e)),
            Done::Panic => Some(Failure::Panic),
        }
    }
}
