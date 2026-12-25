mod never_started;

pub use never_started::NeverStarted;

use super::join::Spawned;
use crate::error::Error;
use std::thread::{Builder, Scope};

/// [`Spawn`] is an idle thread together with options for the OS thread it will get.
///
/// ```
/// # use areamy::{DefaultThread, ThreadBundle, poll};
/// # let encoder = poll::Thread::<DefaultThread>::new();
/// # let mut bundle = ThreadBundle::new();
/// bundle.add(encoder.with().stack_size(32 * 1024));
/// ```
///
/// A poll thread can also [run](crate::poll::Thread::run) on the current OS thread, but there the
/// options would be silently ignored. Hence a [`Spawn`] has no `run`:
///
/// ```compile_fail,E0599
/// use areamy::{DefaultThread, poll};
/// let configured = poll::Thread::<DefaultThread>::new().with().stack_size(64 * 1024);
/// configured.run();
/// ```
#[must_use = "a Spawn does nothing until started or added to a bundle"]
pub struct Spawn<ThreadType> {
    pub(crate) thread: ThreadType,
    pub(crate) options: Options,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    /// Bytes; the platform default when `None`.
    stack_size: Option<usize>,
}

impl<ThreadType> Spawn<ThreadType> {
    pub(crate) fn new(thread: ThreadType) -> Self {
        Self {
            thread,
            options: Options::default(),
        }
    }

    /// Stack size in bytes. Worth setting on embedded, since the default there can be a few KB and a
    /// deep graph needs more.
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.options.stack_size = Some(bytes);
        self
    }
}

impl Options {
    /// The name is a string, since a bundle has already erased the [ThreadId](crate::ThreadId) types.
    pub(crate) fn spawn<'scope, 'env, TaskType>(
        self,
        scope: &'scope Scope<'scope, 'env>,
        thread_name: &'static str,
        task: TaskType,
    ) -> Spawned<'scope>
    where
        TaskType: FnOnce() -> Result<(), Error> + Send + 'scope,
    {
        let mut builder = Builder::new().name(thread_name.into());
        // Unset keeps the platform default, as `scope.spawn` would.
        if let Some(bytes) = self.stack_size {
            builder = builder.stack_size(bytes);
        }
        // A `Builder` reports a refused spawn instead of panicking like `scope.spawn`; the
        // handle keeps it for `join` to return.
        let thread = builder.spawn_scoped(scope, task).map_err(|reason| {
            NeverStarted {
                thread: thread_name,
                reason: Some(reason),
            }
            .into_error()
        });
        Spawned::new(thread, thread_name)
    }
}

#[cfg(test)]
mod tests;
