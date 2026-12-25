use super::first_error::{self, OnFirstError};
use crate::thread::done::Failure;
use crate::thread::join::{BundleJoin, Spawned};
use crate::thread::type_erase::BundledThread;
use std::thread::Scope;

/// [`ThreadBundle`] starts any mix of threads together, so that we can also join them in one place
/// and hear about the first one that fails.
#[derive(Default)]
pub struct ThreadBundle<'params> {
    threads: Vec<Box<dyn BundledThread<'params> + 'params>>,
    on_first_error: Vec<OnFirstError<'params>>,
}

/// The threads of a [`ThreadBundle`] once they run. Join it to see how each of them ended.
pub struct ThreadBundleHandle<'threads> {
    entries: Vec<Spawned<'threads>>,
}

impl<'params> ThreadBundle<'params> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Any idle thread fits, also one with options set through `with()`.
    pub fn add(&mut self, thread: impl BundledThread<'params>) -> &mut Self {
        self.threads.push(Box::new(thread));
        self
    }

    /// Calls `callback` when the first thread fails, by an error or a panic. This is the place to
    /// tell the rest of the program, or to close the inputs that keep the other threads alive.
    ///
    /// It is called at most once however many threads fail, and not at all if they all close
    /// cleanly. You can add several callbacks. They run in the order you added them, and one that
    /// panics doesn't stop the next.
    ///
    /// The callback runs on the thread that failed, so don't block in it. But if the OS refuses to
    /// spawn a thread it runs inside [`start`](Self::start), so don't take a lock that you hold
    /// while starting either.
    ///
    /// The callback is kept until a thread fails or all of them are done. If you move a
    /// [`Writer`](crate::work::Writer) into it then that input stays open and the graph never
    /// closes by itself. So keep the writer in an `Arc<Mutex<Writer>>`, and give the callback a
    /// [`Weak`](alloc::sync::Weak) to that:
    ///
    /// ```
    /// # include!("../../graph/misuse/routines.rs");
    /// # use areamy::{Closeable, DefaultThread, Streams, ThreadBundle, Writes, work::Line};
    /// # use std::sync::{Arc, Mutex};
    /// # fn main() -> Result<(), areamy::error::Error> {
    /// # let encoder = Line::of(pass());
    /// # let mut bundle = ThreadBundle::new();
    /// let writer = Arc::new(Mutex::new(encoder.writer()?));
    /// let weak = Arc::downgrade(&writer);
    /// bundle.on_first_error(move |_| {
    ///     let Some(writer) = weak.upgrade() else { return };
    ///     let _ = writer.lock().unwrap().close();
    /// });
    /// # bundle.add(encoder.stream::<DefaultThread>());
    /// # std::thread::scope(|s| {
    /// #     let handle = bundle.start(s);
    /// #     drop(writer);
    /// #     assert!(handle.join().errors().is_empty());
    /// # });
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// When all went well the input closes as you drop the `Arc`. But if the callback only borrows
    /// the writer, then the writer outlives the scope and you have to close it yourself, also when
    /// all went well. Otherwise the scope waits forever.
    pub fn on_first_error<F>(&mut self, callback: F) -> &mut Self
    where
        F: FnOnce(&Failure) + Send + 'params,
    {
        self.on_first_error.push(Box::new(callback));
        self
    }

    pub fn start<'threads>(
        mut self,
        scope: &'threads Scope<'threads, 'params>,
    ) -> ThreadBundleHandle<'threads>
    where
        'params: 'threads,
    {
        first_error::inject(&mut self.threads, core::mem::take(&mut self.on_first_error));

        let entries = self
            .threads
            .into_iter()
            .map(|t| {
                let (thread_name, options) = (t.thread_name(), t.spawn_options());
                options.spawn(scope, thread_name, t.into_task())
            })
            .collect();

        ThreadBundleHandle { entries }
    }
}

impl<'threads> ThreadBundleHandle<'threads> {
    /// Waits for every thread. The results are in the order the threads were added.
    pub fn join(self) -> BundleJoin {
        BundleJoin::new(self.entries.into_iter().map(Spawned::join).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::ThreadBundle;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::thread::Join;
    use crate::thread::fixtures::{ImmediateClose, Panicker, ThreadA, ThreadB, WorkError};
    use crate::work::{Streams, ThreadStream};

    #[test]
    fn start_and_join_empty() {
        let bundle = ThreadBundle::new();
        std::thread::scope(|s| {
            let handle = bundle.start(s);
            assert!(handle.join().is_empty());
        });
    }

    #[test]
    fn heterogeneous_threads() {
        let _deadline = deadline(DEADLINE);
        let mut bundle = ThreadBundle::new();
        bundle
            .add(ThreadStream::<'_, ThreadA>::new())
            .add(ThreadStream::<'_, ThreadB>::new());
        std::thread::scope(|s| {
            let handle = bundle.start(s);
            let results = handle.join();
            assert_eq!(results.len(), 2);
            assert!(matches!(results[0], Join::Ok));
            assert!(matches!(results[1], Join::Ok));
        });
    }

    #[test]
    fn chaining() {
        let mut bundle = ThreadBundle::new();
        bundle
            .add(ThreadStream::<'_, ThreadA>::new())
            .add(ThreadStream::<'_, ThreadA>::new())
            .add(ThreadStream::<'_, ThreadB>::new());
        assert_eq!(bundle.threads.len(), 3);
    }

    #[test]
    fn work_error_appears_in_results() {
        let thread_a = WorkError::<ThreadA>::new().stream();

        let thread_b = ImmediateClose::<ThreadB>::new().stream();

        let mut bundle = ThreadBundle::new();
        bundle.add(thread_a).add(thread_b);

        std::thread::scope(|s| {
            let results = bundle.start(s).join();
            assert!(matches!(results[0], Join::Error(_)));
            assert!(matches!(results[1], Join::Ok));
        });
    }

    #[test]
    fn panic_appears_as_panic_variant() {
        let thread_a = Panicker::<ThreadA>::new().stream();

        let thread_b = ThreadStream::<'_, ThreadB>::new();

        let mut bundle = ThreadBundle::new();
        bundle.add(thread_a).add(thread_b);

        std::thread::scope(|s| {
            let results = bundle.start(s).join();
            assert!(matches!(results[0], Join::Panic(_)));
            assert!(matches!(results[1], Join::Ok));
        });
    }

    #[test]
    fn multiple_panics_each_recorded() {
        let thread_a = Panicker::<ThreadA>::new().stream();

        let thread_b = Panicker::<ThreadB>::new().stream();

        let mut bundle = ThreadBundle::new();
        bundle.add(thread_a).add(thread_b);

        std::thread::scope(|s| {
            let results = bundle.start(s).join();
            assert!(matches!(results[0], Join::Panic(_)));
            assert!(matches!(results[1], Join::Panic(_)));
        });
    }
}
