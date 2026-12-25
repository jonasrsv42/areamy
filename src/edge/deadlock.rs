//! Logging around full edges, so that we can find deadlocks.

/// Runs `f`, a push that may block, and logs "blocked" before it and "unblocked" after, also when
/// it fails or panics. A "blocked" that never gets its "unblocked" is a deadlock, or a producer
/// that others keep getting ahead of.
pub(crate) fn deadlock<R>(node: &str, edge: usize, f: impl FnOnce() -> R) -> R {
    log(node, edge, "blocked");
    // Dropped after `f`, on every exit path.
    let _unblocked = Unblocked { node, edge };
    f()
}

struct Unblocked<'a> {
    node: &'a str,
    edge: usize,
}

impl Drop for Unblocked<'_> {
    fn drop(&mut self) {
        log(self.node, self.edge, "unblocked");
    }
}

/// Like "blocked", but for a node that lets others run while it waits. A "parked" without a
/// "resumed" is a stall.
pub(crate) fn parked(node: &str, edge: usize) {
    log(node, edge, "parked");
}

pub(crate) fn resumed(node: &str, edge: usize) {
    log(node, edge, "resumed");
}

/// Only with the `trace` feature. It logs every full edge, and an edge being full is perfectly
/// normal.
fn log(node: &str, edge: usize, state: &str) {
    #[cfg(feature = "trace")]
    crate::thread::isolate::isolate(|| eprintln!("{node} edge {edge}: {state}"));
    #[cfg(not(feature = "trace"))]
    let _ = (node, edge, state);
}
