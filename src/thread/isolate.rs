use core::mem::forget;
use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

/// Runs `code` and returns whether it panicked, so that a panic in user code doesn't take the
/// thread down with it. `eprintln!` needs this too, since it panics when stderr can't be written.
///
/// The panic's payload is also user code and its `Drop` may panic. So we drop it here, isolated as
/// well, and leak what that throws.
pub(crate) fn isolate(code: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(code)) else {
        return false;
    };
    if let Err(thrown) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        forget(thrown);
    }
    true
}
