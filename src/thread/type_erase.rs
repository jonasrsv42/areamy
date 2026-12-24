//! Internal type-erasure for [`ThreadBundle`].
//!
//! Lets the bundle store a mixed bag of [`ThreadStream`] (sync) and
//! [`poll::Thread`] (async)
//! behind a uniform `Box<dyn ...>` interface.
//!
//! Each erased thread exposes a `run()` that drives its work loop
//! synchronously. The bundle's [`start`](crate::thread::ThreadBundle::start)
//! spawns each `run()` into the user-provided scope.
//!
//! [`ThreadBundle`]: crate::thread::ThreadBundle
//! [`ThreadStream`]: crate::work::ThreadStream

use super::callback::OnDone;
use super::{Spawn, SpawnOptions};
use crate::error::Error;

/// The bundle's task, run on its own OS thread.
pub type Task<'params> = Box<dyn FnOnce() -> Result<(), Error> + Send + 'params>;

/// Trait for type-erased idle threads. Bundle owns these and spawns each one's
/// [`into_task`](Self::into_task) at start time.
pub trait BundledThread<'params>: Send + 'params {
    /// Register a callback to fire when this thread exits. See
    /// [`ThreadStream::on_done`] for the contract.
    fn on_done(&mut self, callback: OnDone<'params>);

    /// The thread's work loop as a task: `Ok(())` on clean exit, `Err` on failure. Its exit
    /// guard already holds the `on_done` callbacks, so a task dropped unrun still fires them.
    fn into_task(self: Box<Self>) -> Task<'params>;

    /// [ThreadId::name], carried past the erasure: names the OS thread and labels a panic.
    fn thread_name(&self) -> &'static str;

    /// How the bundle spawns its OS thread: set through a [Spawn], the defaults otherwise.
    fn spawn_options(&self) -> SpawnOptions;
}

/// A configured thread: the bundle runs the thread inside with its options.
impl<'params, ThreadType> BundledThread<'params> for Spawn<ThreadType>
where
    ThreadType: BundledThread<'params>,
{
    fn on_done(&mut self, callback: OnDone<'params>) {
        self.thread.on_done(callback);
    }

    fn into_task(self: Box<Self>) -> Task<'params> {
        Box::new(self.thread).into_task()
    }

    fn thread_name(&self) -> &'static str {
        self.thread.thread_name()
    }

    fn spawn_options(&self) -> SpawnOptions {
        self.options
    }
}
