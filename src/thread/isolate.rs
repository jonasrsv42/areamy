//! [isolate]: run user code so that no panic of it gets out.

use core::mem::forget;
use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

/// Runs `user_code` and returns whether it panicked. The panic's payload is user code too: its
/// `Drop` may panic, so it is dropped here, isolated, and what that throws is leaked.
pub(super) fn isolate(user_code: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(user_code)) else {
        return false;
    };
    if let Err(thrown) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        forget(thrown);
    }
    true
}
