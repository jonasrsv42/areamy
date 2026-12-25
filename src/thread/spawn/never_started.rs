use crate::any_err;
use crate::error::{AnyErr, Error};

/// [`NeverStarted`] is the error of a thread the OS refused to spawn. We can find it with
/// `error.is::<NeverStarted>()`.
#[derive(Debug)]
#[non_exhaustive]
pub struct NeverStarted {
    pub thread: &'static str,
    /// Why the OS refused. Only the error from `join` has it, since `on_done` callbacks are called
    /// before the reason is known.
    pub reason: Option<std::io::Error>,
}

impl core::fmt::Display for NeverStarted {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "thread {} never started", self.thread)?;
        match &self.reason {
            Some(reason) => write!(f, ": {reason}"),
            None => write!(f, ": the OS refused to spawn it"),
        }
    }
}

impl core::error::Error for NeverStarted {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        self.reason
            .as_ref()
            .map(|reason| reason as &(dyn core::error::Error + 'static))
    }
}

impl NeverStarted {
    pub(crate) fn into_error(self) -> Error {
        any_err!(Box::new(self) as Box<dyn AnyErr>)
    }
}
