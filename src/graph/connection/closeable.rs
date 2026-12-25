use crate::error::Error;

mod default;

/// A [`Closeable`] can be closed to signal no more data will be sent.
///
/// What that means when several are sending, e.g. if the first or the last close counts, is up to
/// the implementation.
pub trait Closeable {
    fn close(&mut self) -> Result<(), Error>;
}
