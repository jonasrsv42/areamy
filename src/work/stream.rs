//! Runs a work graph on its own thread.
//!
//! A [`ThreadStream`] hasn't started yet and a [`ThreadStreamHandle`] has, so we can't add nodes to
//! a running thread by mistake.
//!
//! The nodes are dropped as soon as the work is done, which closes their edges. That way other
//! threads find out that this one is done without having to join it first.

use crate::error::Error;
use crate::graph::{self, Add};
use crate::thread::SpawnOptions;
use crate::thread::callback::{self, InitGuard, OnDone};
use crate::thread::done::Done;
use crate::thread::join::{Join, Spawned};
use crate::thread::type_erase::{BundledThread, Task};
use crate::thread::{Spawn, ThreadId};
use crate::work::Workable;
use crate::work::work_each;
use std::thread::Scope;

type Workables<'params, ThreadIdType> = Vec<Box<dyn Workable<ThreadId = ThreadIdType> + 'params>>;

/// Work until nothing is left. A closed workable is dropped right away and its edges with it, so
/// that the others on this thread notice.
#[cfg_attr(feature = "silent", allow(unused_variables))]
fn work_loop<'params, ThreadIdType: ThreadId>(
    workables: &mut Workables<'params, ThreadIdType>,
) -> Result<(), Error> {
    while !workables.is_empty() {
        work_each(workables).inspect_err(|error| {
            #[cfg(not(feature = "silent"))]
            crate::thread::isolate::isolate(|| {
                eprintln!("In thread {} error: {}", ThreadIdType::name(), error)
            });
        })?;
    }
    Ok(())
}

/// Takes the workables by value so that they are dropped, and their edges closed, before `on_done`
/// fires.
fn run<'params, ThreadIdType: ThreadId>(
    mut workables: Workables<'params, ThreadIdType>,
) -> Result<(), Error> {
    work_loop(&mut workables)
}

/// A thread that hasn't started yet.
///
/// ```ignore
/// let thread = encoder.stream::<EncoderThread>();
/// std::thread::scope(|s| thread.start(s).join());
/// ```
#[must_use = "start the thread or add it to a bundle; dropping it drops the subgraph"]
pub struct ThreadStream<'params, ThreadIdType>
where
    ThreadIdType: ThreadId,
{
    pub(crate) workables: Workables<'params, ThreadIdType>,
    pub(crate) on_done: Vec<OnDone<'params>>,
}

/// [`Streams`] puts a node on its own thread, together with everything it owns.
pub trait Streams<'params>: Sized {
    fn stream<ThreadIdType>(self) -> ThreadStream<'params, ThreadIdType>
    where
        ThreadIdType: ThreadId,
        Self: Workable<ThreadId = ThreadIdType> + 'params,
    {
        ThreadStream {
            workables: vec![Box::new(self)],
            on_done: Vec::new(),
        }
    }
}

impl<NodeType: graph::Node> Streams<'_> for NodeType {}

/// A running thread. Dropping this doesn't stop it, and the scope still waits for it.
pub struct ThreadStreamHandle<'threads> {
    spawned: Spawned<'threads>,
}

impl<'params, ThreadIdType> Default for ThreadStream<'params, ThreadIdType>
where
    ThreadIdType: ThreadId,
{
    fn default() -> Self {
        Self {
            workables: Vec::new(),
            on_done: Vec::new(),
        }
    }
}

impl<'params, ThreadIdType> ThreadStream<'params, ThreadIdType>
where
    ThreadIdType: ThreadId,
{
    pub fn new() -> Self {
        Self::default()
    }

    /// Call `callback` when the thread is done, no matter if it closed, failed or panicked. By then
    /// its nodes are dropped, so their edges are closed.
    ///
    /// ```ignore
    /// thread.on_done(|_| alive.store(false, Ordering::Relaxed));
    /// ```
    ///
    /// It runs on the thread that ends, which can't be joined until it returns. So don't block in
    /// it, e.g. on a bounded channel or on a lock held by someone who waits for this thread. If the
    /// OS refuses to start the thread it runs inside of [`start`](Self::start) instead, with a
    /// [`NeverStarted`](crate::thread::NeverStarted) error, so don't take a lock that you hold
    /// while starting either.
    ///
    /// Don't let it own a [`Writer`](crate::work::Writer) into this same thread, since that keeps
    /// the input open and the thread never ends.
    ///
    /// If it panics the other callbacks still run. With `panic = "abort"` any panic ends the
    /// process before anything can be called.
    pub fn on_done<F>(&mut self, callback: F) -> &mut Self
    where
        F: FnOnce(&Done) + Send + 'params,
    {
        self.on_done.push(Box::new(callback));
        self
    }

    /// The guard is made out here and not in the closure, so that `on_done` also fires when the OS
    /// refuses to start the thread and the closure is dropped without running.
    pub(crate) fn into_task(self) -> impl FnOnce() -> Result<(), Error> + Send + 'params {
        /// One struct for the sake of drop order. If the task never runs the workables drop first
        /// and close their edges, and then the guard fires `on_done`, same as on every other exit.
        struct Unrun<'params, ThreadIdType: ThreadId> {
            workables: Workables<'params, ThreadIdType>,
            guard: InitGuard<'params>,
        }
        let Self { workables, on_done } = self;
        let unrun = Unrun {
            workables,
            guard: InitGuard::new(ThreadIdType::name(), on_done),
        };
        move || {
            let Unrun { workables, guard } = unrun;
            let guard = guard.start();
            let result = run(workables);
            let callbacks = guard.drain();
            let done = match &result {
                Ok(()) => Done::Close,
                Err(e) => Done::Error(e),
            };
            callback::fire(callbacks, &done);
            result
        }
    }

    /// Start the thread in `scope`. It runs until all of its nodes have closed or one of them
    /// fails.
    pub fn start<'threads>(
        self,
        scope: &'threads Scope<'threads, 'params>,
    ) -> ThreadStreamHandle<'threads>
    where
        'params: 'threads,
    {
        self.with().start(scope)
    }

    /// Configure the OS thread before we start it, e.g.
    /// `thread.with().stack_size(64 * 1024).start(s)`.
    pub fn with(self) -> Spawn<Self> {
        Spawn::new(self)
    }
}

impl<'params, ThreadIdType: ThreadId> Spawn<ThreadStream<'params, ThreadIdType>> {
    pub fn start<'threads>(
        self,
        scope: &'threads Scope<'threads, 'params>,
    ) -> ThreadStreamHandle<'threads>
    where
        'params: 'threads,
    {
        let Spawn { thread, options } = self;
        ThreadStreamHandle {
            spawned: options.spawn(scope, ThreadIdType::name(), thread.into_task()),
        }
    }
}

impl<'threads> ThreadStreamHandle<'threads> {
    /// Wait for the thread to finish and see how it went.
    pub fn join(self) -> Join {
        self.spawned.join()
    }
}

impl<'params, ThreadIdType: ThreadId> Add<dyn Workable<ThreadId = ThreadIdType> + 'params>
    for ThreadStream<'params, ThreadIdType>
{
    fn add(
        &mut self,
        workable: Box<dyn Workable<ThreadId = ThreadIdType> + 'params>,
    ) -> Result<(), Error> {
        self.workables.push(workable);
        Ok(())
    }
}

impl<'params, ThreadIdType: ThreadId> BundledThread<'params>
    for ThreadStream<'params, ThreadIdType>
{
    fn on_done(&mut self, callback: OnDone<'params>) {
        ThreadStream::on_done(self, move |done| callback(done));
    }

    fn into_task(self: Box<Self>) -> Task<'params> {
        Box::new((*self).into_task())
    }

    fn thread_name(&self) -> &'static str {
        ThreadIdType::name()
    }

    fn spawn_options(&self) -> SpawnOptions {
        SpawnOptions::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::closed;
    use crate::thread::Threaded;
    use crate::thread::fixtures::{Bomb, ImmediateClose, Panicker, WorkError};

    crate::thread_id!(TestThread);

    #[test]
    fn start_and_join_empty_thread() {
        let thread = ThreadStream::<'_, TestThread>::new();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    #[test]
    fn closed_workable_exits_cleanly() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(ImmediateClose::new())).unwrap();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    #[test]
    fn stream_infers_thread_from_root() {
        let thread = ImmediateClose::<TestThread>::new().stream();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    crate::thread_id!(MacroThread, pub(crate) OtherMacroThread);

    #[test]
    fn thread_id_macro_declares_thread_ids() {
        let _a = ThreadStream::<'_, MacroThread>::new();
        let _b = ThreadStream::<'_, OtherMacroThread>::new();
    }

    #[test]
    fn work_error_is_reported() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(WorkError::new())).unwrap();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            match handle.join() {
                Join::Error(e) => assert!(e.to_string().contains("work failed")),
                other => panic!("expected Error, got {:?}", other),
            }
        });
    }

    #[test]
    fn panic_is_reported_as_panic_variant() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(Panicker::new())).unwrap();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            match handle.join() {
                Join::Panic(e) => assert!(e.to_string().contains("panicked")),
                other => panic!("expected Panic, got {:?}", other),
            }
        });
    }

    // ---- on_done callback coverage ----

    use alloc::sync::Arc;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// Records what kind of `Done` the callback observed.
    #[derive(Debug, PartialEq)]
    enum Observed {
        Close,
        Error(String),
        Panic,
    }

    fn record(seen: Arc<Mutex<Vec<Observed>>>) -> impl FnOnce(&Done) + Send + 'static {
        move |done| {
            let obs = match done {
                Done::Close => Observed::Close,
                Done::Error(e) => Observed::Error(e.to_string()),
                Done::Panic => Observed::Panic,
            };
            seen.lock().unwrap().push(obs);
        }
    }

    #[test]
    fn on_done_fires_close_on_clean_exit() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(ImmediateClose::new())).unwrap();

        let seen = Arc::new(Mutex::new(Vec::new()));
        thread.on_done(record(seen.clone()));

        std::thread::scope(|s| {
            let _ = thread.start(s).join();
        });
        assert_eq!(*seen.lock().unwrap(), vec![Observed::Close]);
    }

    #[test]
    fn on_done_fires_error_on_work_failure() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(WorkError::new())).unwrap();

        let seen = Arc::new(Mutex::new(Vec::new()));
        thread.on_done(record(seen.clone()));

        std::thread::scope(|s| {
            let _ = thread.start(s).join();
        });
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        match &seen[0] {
            Observed::Error(msg) => assert!(msg.contains("work failed")),
            other => panic!("expected Error, got {:?}", other),
        }
    }

    #[test]
    fn on_done_fires_panic_on_panic() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(Panicker::new())).unwrap();

        let seen = Arc::new(Mutex::new(Vec::new()));
        thread.on_done(record(seen.clone()));

        std::thread::scope(|s| {
            let _ = thread.start(s).join();
        });
        assert_eq!(*seen.lock().unwrap(), vec![Observed::Panic]);
    }

    #[test]
    fn on_done_multiple_callbacks_fire_in_registration_order() {
        let order = Mutex::new(Vec::<u32>::new());
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(ImmediateClose::new())).unwrap();

        thread.on_done(|_| order.lock().unwrap().push(1));
        thread.on_done(|_| order.lock().unwrap().push(2));
        thread.on_done(|_| order.lock().unwrap().push(3));

        std::thread::scope(|s| {
            let _ = thread.start(s).join();
        });
        assert_eq!(*order.lock().unwrap(), vec![1, 2, 3]);
    }

    #[test]
    fn on_done_no_callback_when_none_registered() {
        // Sanity: the bookkeeping path works when nothing's registered.
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(ImmediateClose::new())).unwrap();
        std::thread::scope(|s| {
            assert!(matches!(thread.start(s).join(), Join::Ok));
        });
    }

    /// A workable that holds a sentinel which records its drop order
    /// — used to verify that callbacks fire *after* workables drop.
    struct DropMarker {
        marker: Arc<AtomicUsize>,
        counter: Arc<AtomicUsize>,
    }
    impl graph::Node for DropMarker {}
    impl Threaded for DropMarker {
        type ThreadId = TestThread;
    }

    impl Workable for DropMarker {
        fn work(&mut self) -> Result<(), Error> {
            Err(closed!())
        }
    }
    impl Drop for DropMarker {
        fn drop(&mut self) {
            // Stamp this marker with a monotonically increasing tick.
            let tick = self.counter.fetch_add(1, Ordering::SeqCst);
            self.marker.store(tick + 1, Ordering::SeqCst);
        }
    }

    /// A panicking on_done callback during clean exit must not
    /// propagate (would convert Join::Ok to Join::Panic) and must not
    /// prevent later callbacks from running.
    #[test]
    fn on_done_panic_on_normal_path_is_isolated() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(ImmediateClose::new())).unwrap();

        let seen = Arc::new(Mutex::new(Vec::<u32>::new()));
        let s1 = seen.clone();
        let s3 = seen.clone();
        thread.on_done(move |_| s1.lock().unwrap().push(1));
        thread.on_done(|_| panic!("callback 2 panics"));
        thread.on_done(move |_| s3.lock().unwrap().push(3));

        std::thread::scope(|s| {
            assert!(matches!(thread.start(s).join(), Join::Ok));
        });
        assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
    }

    /// A panicking on_done callback fired from the panic path must
    /// not double-panic (which would abort the process) and must not
    /// prevent later callbacks from running.
    #[test]
    fn on_done_panic_on_panic_path_is_isolated() {
        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread.add(Box::new(Panicker::new())).unwrap();

        let seen = Arc::new(Mutex::new(Vec::<u32>::new()));
        let s1 = seen.clone();
        let s3 = seen.clone();
        thread.on_done(move |_| s1.lock().unwrap().push(1));
        thread.on_done(|_| std::panic::panic_any(Bomb));
        thread.on_done(move |_| s3.lock().unwrap().push(3));

        // If `callback::invoke` let the callback's panic or its payload's
        // out, it would abort and this assert would never run.
        std::thread::scope(|sc| match thread.start(sc).join() {
            Join::Panic(_) => {}
            other => panic!("expected Join::Panic, got {:?}", other),
        });
        assert_eq!(*seen.lock().unwrap(), vec![1, 3]);
    }

    #[test]
    fn on_done_fires_after_workables_drop() {
        let counter = Arc::new(AtomicUsize::new(0));
        let workable_drop_tick = Arc::new(AtomicUsize::new(0));
        let callback_tick = Arc::new(AtomicUsize::new(0));

        let mut thread = ThreadStream::<'_, TestThread>::new();
        thread
            .add(Box::new(DropMarker {
                marker: workable_drop_tick.clone(),
                counter: counter.clone(),
            }))
            .unwrap();

        let cb_tick = callback_tick.clone();
        let cb_counter = counter.clone();
        thread.on_done(move |_| {
            let tick = cb_counter.fetch_add(1, Ordering::SeqCst);
            cb_tick.store(tick + 1, Ordering::SeqCst);
        });

        std::thread::scope(|s| {
            let _ = thread.start(s).join();
        });
        let w = workable_drop_tick.load(Ordering::SeqCst);
        let c = callback_tick.load(Ordering::SeqCst);
        assert!(
            w > 0 && c > w,
            "workable drop ({}) must precede callback ({})",
            w,
            c
        );
    }
}
