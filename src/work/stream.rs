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
    use crate::thread::ThreadBundle;
    use crate::thread::fixtures::{Bomb, closes, defused, fails, node, panics};
    use alloc::sync::Arc;
    use std::panic::panic_any;
    use std::sync::Mutex;

    crate::thread_id!(TestThread);

    #[test]
    fn start_and_join_empty_thread() {
        let thread = ThreadStream::<'_, TestThread>::new();
        std::thread::scope(|s| {
            let handle = thread.start(s);
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    type Log = Arc<Mutex<Vec<String>>>;
    type Start = fn(ThreadStream<'static, TestThread>) -> Join;

    /// Logs its own drop.
    struct Dropped(&'static str, Log);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.1.lock().unwrap().push(format!("{} dropped", self.0));
        }
    }

    fn bundled(thread: impl BundledThread<'static>) -> Join {
        let mut bundle = ThreadBundle::new();
        bundle.add(thread);
        let joins = std::thread::scope(|s| bundle.start(s).join());
        joins.into_iter().next().unwrap()
    }

    /// Everything that happens to a thread with a node `a` that ends by `end` and a node `b` that
    /// closes on its second turn, and then what `join` returns.
    fn life(start: Start, end: fn() -> Result<(), Error>) -> String {
        let log = Log::default();
        let a = Dropped("a", log.clone());
        let a = node(move || {
            a.1.lock().unwrap().push("a".into());
            end()
        });
        let b = Dropped("b", log.clone());
        let mut turns = 0;
        let b = node(move || {
            b.1.lock().unwrap().push("b".into());
            turns += 1;
            if turns == 2 { Err(closed!()) } else { Ok(()) }
        });
        let mut thread = ThreadStream::new();
        thread.add(Box::new(a)).unwrap();
        thread.add(Box::new(b)).unwrap();

        let record = |name: &'static str| {
            let log = log.clone();
            move |done: &Done| {
                let done = match done {
                    Done::Close => "close".into(),
                    Done::Error(e) => e.kind.to_string(),
                    Done::Panic => "panic".into(),
                };
                log.lock().unwrap().push(format!("{name}: {done}"));
            }
        };
        // One that panics stops neither the next one nor the thread.
        thread
            .on_done(record("first"))
            .on_done(|_| panic!("callback panics"))
            .on_done(|_| panic_any(Bomb))
            .on_done(record("last"));

        let join = match defused(|| start(thread)) {
            Join::Ok => "ok".into(),
            Join::Error(e) => format!("error {}", e.kind),
            Join::Panic(e) => format!("panic {}", e.kind),
        };
        let mut log = core::mem::take(&mut *log.lock().unwrap());
        log.push(join);
        log.join(", ").replace("\n\n", " ")
    }

    /// Its nodes are dropped, then each callback is called once in the order we added them, and
    /// last `join` tells how it ended.
    #[test]
    fn a_thread_ends_in_order_however_it_ends() {
        let starts: [Start; 4] = [
            |thread| std::thread::scope(|s| thread.start(s).join()),
            |thread| std::thread::scope(|s| thread.with().start(s).join()),
            |thread| bundled(thread),
            |thread| bundled(thread.with()),
        ];
        for start in starts {
            assert_eq!(
                life(start, closes),
                "a, a dropped, b, b, b dropped, first: close, last: close, ok"
            );
            assert_eq!(
                life(start, fails),
                "a, a dropped, b dropped, first: Fatal work failed, last: Fatal work failed, \
                 error Fatal work failed"
            );
            assert_eq!(
                life(start, panics),
                "a, a dropped, b dropped, first: panic, last: panic, \
                 panic Fatal Thread TestThread panicked: intentional panic"
            );
        }
    }

    /// The same when the OS refuses us the thread, except that no node gets a turn.
    #[test]
    fn a_refused_thread_ends_in_order_too() {
        /// More stack than any OS will map.
        const IMPOSSIBLE: usize = usize::MAX / 2;
        let starts: [Start; 2] = [
            |thread| {
                let thread = thread.with().stack_size(IMPOSSIBLE);
                std::thread::scope(|s| thread.start(s).join())
            },
            |thread| bundled(thread.with().stack_size(IMPOSSIBLE)),
        ];
        for start in starts {
            let refused = "thread TestThread never started: ";
            let life = life(start, closes);
            let expected = format!(
                "a dropped, b dropped, first: {refused}the OS refused to spawn it, \
                 last: {refused}the OS refused to spawn it, error {refused}"
            );
            // The OS's own words follow.
            assert!(life.starts_with(&expected), "{life}");
        }
    }
}
