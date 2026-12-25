use core::time::Duration;
use std::time::Instant;

/// About 30 years. No process runs for that long, and it still fits when we add it to an `Instant`.
const FAR_FUTURE: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 30);

/// `timeout` from now, or [FAR_FUTURE] if that is more than an `Instant` can hold. So
/// `Duration::MAX` works as "never" and doesn't panic.
pub(crate) fn deadline_after(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout).unwrap_or(now + FAR_FUTURE)
}
