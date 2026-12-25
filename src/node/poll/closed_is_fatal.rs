use crate::error::{Error, ErrorKind};
use core::any::type_name;

/// The node decides when it ends, so `Closed` from its routine is a bug. If we passed it on it would
/// look like one of the edges had closed.
pub(super) fn closed_is_fatal<RoutineType>(error: Error) -> Error {
    if !error.is_closed() {
        return error;
    }
    Error {
        kind: ErrorKind::Fatal(format!(
            "routine returned Closed, but only its node decides when it ends: {}",
            type_name::<RoutineType>()
        )),
        ..error
    }
}
