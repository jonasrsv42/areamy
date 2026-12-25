use crate::error::{Error, ErrorKind};

/// Every error from a routine goes through here. The node decides when it ends, so `Closed` from the
/// routine is a bug, and if we passed it on it would look like one of the edges had closed. We keep
/// its location, so that you can see where it came from.
pub(super) fn closed_is_fatal(error: Error) -> Error {
    if !error.is_closed() {
        return error;
    }
    Error {
        kind: ErrorKind::Fatal(
            "routine returned Closed, but only its node decides when it ends".into(),
        ),
        ..error
    }
}
