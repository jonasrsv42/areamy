use super::callback::OnDone;
use super::{Spawn, SpawnOptions};
use crate::error::Error;

/// Everything a thread does, as one call.
pub type Task<'params> = Box<dyn FnOnce() -> Result<(), Error> + Send + 'params>;

/// An idle thread with its type erased, so that a bundle can hold any mix of them.
pub trait BundledThread<'params>: Send + 'params {
    fn on_done(&mut self, callback: OnDone<'params>);

    /// The task owns the `on_done` callbacks, so dropping it before it ran still calls them.
    fn into_task(self: Box<Self>) -> Task<'params>;

    /// [ThreadId::name](crate::ThreadId::name), since the type itself is erased.
    fn thread_name(&self) -> &'static str;

    /// The defaults, unless set through a [Spawn].
    fn spawn_options(&self) -> SpawnOptions;
}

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
