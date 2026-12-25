use crate::error::Error;
use crate::fatal;
use crate::thread::isolate::isolate;
use core::any::Any;
use std::thread::ScopedJoinHandle;

/// Outcome of joining a single thread.
#[derive(Debug)]
pub enum Join {
    /// All nodes closed, so the thread ended cleanly.
    Ok,
    /// The thread failed, or the OS refused to spawn it.
    Error(Error),
    /// The thread panicked. The error has the thread's name and the panic's message.
    Panic(Error),
}

/// One [Join] per thread, in the order they were added to the
/// [`ThreadBundle`](crate::thread::ThreadBundle).
///
/// ```
/// # let bundle = areamy::ThreadBundle::new();
/// std::thread::scope(|s| {
///     for error in bundle.start(s).join().errors() {
///         eprintln!("{error}");
///     }
/// });
/// ```
#[derive(Debug)]
pub struct BundleJoin {
    results: Vec<Join>,
}

impl BundleJoin {
    pub fn new(results: Vec<Join>) -> Self {
        Self { results }
    }

    /// Only what went wrong, panics included.
    pub fn errors(self) -> Vec<Error> {
        self.results
            .into_iter()
            .filter_map(|j| match j {
                Join::Error(e) | Join::Panic(e) => Some(e),
                Join::Ok => None,
            })
            .collect()
    }
}

impl IntoIterator for BundleJoin {
    type Item = Join;
    type IntoIter = alloc::vec::IntoIter<Join>;

    fn into_iter(self) -> Self::IntoIter {
        self.results.into_iter()
    }
}

/// Reads like a slice, e.g. `joins[0]` or `joins.iter()`.
impl core::ops::Deref for BundleJoin {
    type Target = [Join];

    fn deref(&self) -> &[Join] {
        &self.results
    }
}

/// A spawned OS thread, or why it couldn't be spawned.
pub(crate) struct Spawned<'threads> {
    thread: Result<ScopedJoinHandle<'threads, Result<(), Error>>, Error>,
    /// The name we put in the error of a panic.
    name: &'static str,
}

impl<'threads> Spawned<'threads> {
    pub(crate) fn new(
        thread: Result<ScopedJoinHandle<'threads, Result<(), Error>>, Error>,
        name: &'static str,
    ) -> Self {
        Self { thread, name }
    }

    /// Waits for the thread to end. One that never started returns its error right away.
    pub(crate) fn join(self) -> Join {
        match self.thread.map(ScopedJoinHandle::join) {
            Err(never_started) => Join::Error(never_started),
            Ok(Ok(Ok(()))) => Join::Ok,
            Ok(Ok(Err(e))) => Join::Error(e),
            Ok(Err(panic)) => {
                let error = fatal!(
                    "Thread {} panicked: {}",
                    self.name,
                    // The payload, not its box: `Box<dyn Any>` is `Any` itself, so `&panic` would
                    // downcast the box and never find the message.
                    panic_message(&*panic)
                );
                isolate(move || drop(panic));
                Join::Panic(error)
            }
        }
    }
}

/// The text of a panic payload: what `panic!` was given, as `&str` or `String`.
fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

#[cfg(test)]
mod tests {
    use super::Join;
    use crate::thread::SpawnOptions;
    use crate::thread::fixtures::{Bomb, Panicker, ThreadA};
    use crate::work::Streams;
    use std::panic::{catch_unwind, panic_any};

    /// A panic's label names the thread and keeps what `panic!` said.
    #[test]
    fn a_panic_label_names_the_thread_and_keeps_the_message() {
        let stream = Panicker::<ThreadA>::new().stream();
        let label = std::thread::scope(|s| match stream.start(s).join() {
            Join::Panic(e) => format!("{e}"),
            other => panic!("expected Join::Panic, got {other:?}"),
        });
        assert!(label.contains("Thread ThreadA panicked"), "{label}");
        assert!(label.contains("intentional panic"), "{label}");
    }

    #[test]
    fn a_payload_that_panics_on_drop_is_still_a_join_panic() {
        // Caught, since the test harness hangs on a [Bomb].
        let joined = catch_unwind(|| {
            std::thread::scope(|s| {
                let thread = SpawnOptions::default().spawn(s, "bomb", || panic_any(Bomb));
                thread.join()
            })
        });
        assert!(matches!(joined, Ok(Join::Panic(_))));
    }
}
