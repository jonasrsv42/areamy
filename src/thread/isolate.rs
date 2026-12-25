//! [isolate]: run code so that no panic of it gets out: a user's, or `eprintln!`, which panics when
//! stderr can't be written.

use core::mem::forget;
use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

/// Runs `code` and returns whether it panicked. The panic's payload is user code too: its
/// `Drop` may panic, so it is dropped here, isolated, and what that throws is leaked.
pub(crate) fn isolate(code: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(code)) else {
        return false;
    };
    if let Err(thrown) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        forget(thrown);
    }
    true
}
