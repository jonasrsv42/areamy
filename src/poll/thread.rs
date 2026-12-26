pub(crate) mod tls;

use crate::error::{Error, ErrorKind};
use crate::fatal;
use crate::poll::graph::{GraphBuilder, Placed, Reservations, Reserved, Runtime};
use crate::poll::scheduler::Consumer;
use crate::thread::SpawnOptions;
use crate::thread::callback::{self, InitGuard, OnDone};
use crate::thread::done::Done;
use crate::thread::join::Spawned;
use crate::thread::type_erase::{BundledThread, Task};
use crate::thread::{Join, Spawn, ThreadId};
use std::thread::Scope;

/// A thread that runs many poll nodes. [Thread::add] the nodes and then [Thread::start] it.
///
/// Use a [ThreadId] type for one poll thread only. We match nodes to their thread by that type, so
/// two threads that share one can't be told apart.
pub struct Thread<'params, ThreadIdType: ThreadId> {
    builders: Vec<Box<dyn GraphBuilder<'params, ThreadIdType> + 'params>>,
    reservations: Reservations<ThreadIdType>,
    on_done: Vec<OnDone<'params>>,
}

/// A running [Thread]. [Join](Self::join) it to learn how it ended.
pub struct ThreadHandle<'threads> {
    spawned: Spawned<'threads>,
}

impl<'params, ThreadIdType: ThreadId> Default for Thread<'params, ThreadIdType> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    pub fn new() -> Self {
        Self {
            builders: Vec::new(),
            reservations: Reservations::new(),
            on_done: Vec::new(),
        }
    }

    /// Call `callback` once when the thread is done, however it ended. It may have closed, failed
    /// or panicked. By then its nodes are dropped, so their edges are closed.
    ///
    /// It runs on the thread that ends, which can't be joined until it returns, so don't block in
    /// it. If the OS refuses to spawn the thread it runs inside of the call that tried, so don't
    /// hold a lock there that the callback also takes.
    ///
    /// A panic in a callback is caught and the others still run. But with `panic = "abort"` any
    /// panic ends the process and nobody is called.
    ///
    /// The callback lives as long as the thread. If it owns a [`Writer`](crate::work::Writer) into
    /// this same thread then that input stays open, and the thread never ends.
    pub fn on_done<F>(&mut self, callback: F) -> &mut Self
    where
        F: FnOnce(&Done) + Send + 'params,
    {
        self.on_done.push(Box::new(callback));
        self
    }

    /// Get a node before the thread starts, for its waker. Producers on other threads can then hold
    /// it right away. The node must be [claimed](crate::poll::Graph::claim) and added when the
    /// graph is built, otherwise the thread ends with an error as soon as it has started.
    pub fn reserve(&mut self) -> Reserved<ThreadIdType> {
        self.reservations.reserve()
    }

    pub(crate) fn reservations(&mut self) -> &mut Reservations<ThreadIdType> {
        &mut self.reservations
    }

    /// Add a node to the thread. It will be built when the thread starts.
    pub fn add(&mut self, builder: impl GraphBuilder<'params, ThreadIdType> + 'params) {
        self.builders.push(Box::new(builder));
    }

    /// Run the nodes here, on the current thread, until they are all done. This is for when you
    /// already have a thread to spend on it. [`start`](Self::start) makes one.
    pub fn run(self) -> Result<(), Error> {
        self.into_task()()
    }

    /// The poll loop as a task for any thread. The guard is made out here and not in the closure,
    /// so that `on_done` also fires when the OS refuses us a thread and the task is dropped without
    /// running.
    pub(crate) fn into_task(self) -> impl FnOnce() -> Result<(), Error> + Send + 'params {
        /// One struct for the sake of drop order. If the task never runs, the builders drop first
        /// and close the edges they own, and then the guard fires `on_done`, as on every other
        /// exit.
        struct Unrun<'params, ThreadIdType: ThreadId> {
            builders: Vec<Box<dyn GraphBuilder<'params, ThreadIdType> + 'params>>,
            reservations: Reservations<ThreadIdType>,
            guard: InitGuard<'params>,
        }
        let Self {
            builders,
            reservations,
            on_done,
        } = self;
        let unrun = Unrun {
            builders,
            reservations,
            guard: InitGuard::new(ThreadIdType::name(), on_done),
        };
        move || {
            let Unrun {
                builders,
                reservations,
                guard,
            } = unrun;
            let guard = guard.start();
            let result = match prepare(builders, reservations) {
                Ok((mut runtime, mut consumer)) => poll_loop(&mut runtime, &mut consumer),
                Err(e) => {
                    #[cfg(not(feature = "silent"))]
                    crate::thread::isolate::isolate(|| eprintln!("Thread prepare: {}", e));
                    Err(e)
                }
            };
            let callbacks = guard.drain();
            let done = match &result {
                Ok(()) => Done::Close,
                Err(e) => Done::Error(e),
            };
            callback::fire(callbacks, &done);
            result
        }
    }

    /// Spawn an OS thread and run the nodes on it.
    pub fn start<'threads>(
        self,
        scope: &'threads Scope<'threads, 'params>,
    ) -> ThreadHandle<'threads>
    where
        'params: 'threads,
    {
        self.with().start(scope)
    }

    /// Options for the OS thread, such as its [stack size](Spawn::stack_size).
    pub fn with(self) -> Spawn<Self> {
        Spawn::new(self)
    }
}

impl<'params, ThreadIdType: ThreadId> Spawn<Thread<'params, ThreadIdType>> {
    pub fn start<'threads>(
        self,
        scope: &'threads Scope<'threads, 'params>,
    ) -> ThreadHandle<'threads>
    where
        'params: 'threads,
    {
        let Spawn { thread, options } = self;
        ThreadHandle {
            spawned: options.spawn(scope, ThreadIdType::name(), thread.into_task()),
        }
    }
}

fn prepare<'params, ThreadIdType: ThreadId>(
    builders: Vec<Box<dyn GraphBuilder<'params, ThreadIdType> + 'params>>,
    reservations: Reservations<ThreadIdType>,
) -> Result<(Runtime<'params, ThreadIdType>, Consumer), Error> {
    let mut graph = reservations.local();
    for builder in builders {
        builder.build(&mut graph)?;
    }
    graph.finish()
}

impl<'threads> ThreadHandle<'threads> {
    pub fn join(self) -> Join {
        self.spawned.join()
    }
}

/// Poll whoever is woken and park when nobody is, until every node is done.
///
/// A finished node is dropped right away. That closes its edges, so its neighbours find out now and
/// not when the thread exits.
fn poll_loop<ThreadIdType: ThreadId>(
    runtime: &mut Runtime<ThreadIdType>,
    consumer: &mut Consumer,
) -> Result<(), Error> {
    // So that a `sleep` inside a node finds the timers.
    let _current = tls::ThreadLocalGuard::set(consumer.timers().clone());
    let mut alive = runtime.nodes.len();

    while alive > 0 {
        let node_id = consumer.next();

        // Can't happen. The consumer only gives us ids that its stack has room for, and that was
        // sized from these nodes. We check in case the two ever drift apart.
        let Some(slot) = runtime.nodes.get_mut(node_id) else {
            return Err(fatal!("woken for node {node_id}, not in this graph"));
        };
        let Some(Placed { pollable, cx }) = slot.as_mut() else {
            // Woken after it finished, for example by a producer on another thread. Nothing to do.
            continue;
        };

        match pollable.poll(cx) {
            Ok(core::task::Poll::Pending) => {}
            Ok(core::task::Poll::Ready(()))
            | Err(Error {
                kind: ErrorKind::Closed,
                ..
            }) => {
                *slot = None;
                alive -= 1;
            }
            Err(e) => {
                #[cfg(not(feature = "silent"))]
                crate::thread::isolate::isolate(|| {
                    eprintln!("Thread node {} error: {}", node_id, e)
                });
                return Err(e);
            }
        }
    }

    Ok(())
}

impl<'params, ThreadIdType: ThreadId> BundledThread<'params> for Thread<'params, ThreadIdType> {
    fn on_done(&mut self, callback: OnDone<'params>) {
        Thread::on_done(self, move |done| callback(done));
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
    use crate::edge::sync::Receiver;
    use crate::edge::sync::tests::join_within;
    use crate::graph::Get;
    use crate::node::line::poll::routine::tests::MockLine;
    use crate::poll::{Context, Graph, Pollable};
    use crate::tests::support::{DEADLINE, deadline};
    use crate::thread::Threaded;
    use crate::work::DynSink;
    use crate::{Closeable, Message, Pushes, Via, closed};

    crate::thread_id!(IoThread);

    type InputHandle = Box<DynSink<'static, Message<usize>>>;

    #[test]
    fn async_thread_starts_and_stops() {
        let _deadline = deadline(DEADLINE);
        let mut thread = Thread::<IoThread>::new();

        let node = thread.line(MockLine::new).input().output();

        let mut input: InputHandle = Get::get(&node).unwrap();

        thread.add(node);
        std::thread::scope(|s| {
            let handle = thread.start(s);
            input.close().unwrap();
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    #[test]
    fn async_thread_processes_data() {
        let _deadline = deadline(DEADLINE);
        let mut thread = Thread::<IoThread>::new();

        let mut node = thread.line(MockLine::new).input().output();

        let mut input: InputHandle = Get::get(&node).unwrap();

        let output = Receiver::new();
        node.pushes(&output).unwrap();

        thread.add(node);
        std::thread::scope(|s| {
            let handle = thread.start(s);
            input.push(Message::Data(2)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(4));
            input.close().unwrap();
            assert!(matches!(handle.join(), Join::Ok));
        });
    }

    // ---- on_done callback coverage ----

    use alloc::sync::Arc;
    use std::sync::Mutex;

    #[derive(Debug, PartialEq)]
    enum Observed {
        Close,
        Error(String),
        Panic,
    }

    fn observe(done: &Done) -> Observed {
        match done {
            Done::Close => Observed::Close,
            Done::Error(e) => Observed::Error(e.kind.to_string()),
            Done::Panic => Observed::Panic,
        }
    }

    /// A node that ends its thread on the first poll. Its `Arc` tells whether it is dropped.
    struct Ending {
        end: fn() -> Result<core::task::Poll<()>, Error>,
        _alive: Arc<()>,
    }

    impl Threaded for Ending {
        type ThreadId = IoThread;
    }

    impl Pollable for Ending {
        fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
            (self.end)()
        }
    }

    impl<'params> GraphBuilder<'params, IoThread> for Ending {
        fn build(self: Box<Self>, graph: &mut Graph<'params, IoThread>) -> Result<(), Error> {
            let slot = graph.slot();
            graph.add(slot, *self);
            Ok(())
        }
    }

    #[test]
    fn on_done_hears_how_it_ended_once_the_nodes_are_dropped() {
        let _deadline = deadline(DEADLINE);
        type End = fn() -> Result<core::task::Poll<()>, Error>;
        let ends: [(End, Observed); 4] = [
            (|| Ok(core::task::Poll::Ready(())), Observed::Close),
            (|| Err(closed!()), Observed::Close),
            (
                || Err(fatal!("broke")),
                Observed::Error(fatal!("broke").kind.to_string()),
            ),
            (|| panic!("on purpose"), Observed::Panic),
        ];
        for (end, expected) in ends {
            let node = Arc::new(());
            let seen = Mutex::new(Vec::new());
            let mut thread = Thread::<IoThread>::new();
            thread.add(Ending {
                end,
                _alive: node.clone(),
            });
            thread.on_done(|done| {
                let dropped = Arc::strong_count(&node) == 1;
                seen.lock().unwrap().push((observe(done), dropped));
            });
            std::thread::scope(|s| drop(thread.start(s).join()));
            assert_eq!(*seen.lock().unwrap(), [(expected, true)]);
        }
    }

    #[test]
    fn a_started_thread_is_named_for_its_type() {
        let _deadline = deadline(DEADLINE);
        let name = Mutex::new(None);
        let mut thread = Thread::<IoThread>::new();
        thread.add(Ending {
            end: || Ok(core::task::Poll::Ready(())),
            _alive: Arc::new(()),
        });
        thread.on_done(|_| {
            *name.lock().unwrap() = std::thread::current().name().map(String::from);
        });
        std::thread::scope(|s| drop(thread.start(s).join()));
        assert_eq!(name.lock().unwrap().as_deref(), Some("IoThread"));
    }

    #[test]
    fn a_thread_without_nodes_ends_at_once() {
        let run = std::thread::spawn(|| Thread::<IoThread>::new().run());
        join_within(run).unwrap();
    }

    #[test]
    fn on_done_multiple_callbacks_fire_in_registration_order() {
        let _deadline = deadline(DEADLINE);
        let order = Mutex::new(Vec::<u32>::new());
        let mut thread = Thread::<IoThread>::new();
        let node = thread.line(MockLine::new).input().output();

        let mut input: InputHandle = Get::get(&node).unwrap();
        thread.add(node);

        thread.on_done(|_| order.lock().unwrap().push(1));
        thread.on_done(|_| order.lock().unwrap().push(2));
        thread.on_done(|_| order.lock().unwrap().push(3));

        std::thread::scope(|s| {
            let handle = thread.start(s);
            input.close().unwrap();
            let _ = handle.join();
        });

        assert_eq!(*order.lock().unwrap(), vec![1, 2, 3]);
    }

    /// Closing the writer should propagate through the async chain
    /// and close the output edge.
    #[test]
    fn close_propagates_through_chain() {
        let _deadline = deadline(DEADLINE);
        let mut thread = Thread::<IoThread>::new();

        let parent = thread.line(MockLine::new).input();

        let mut input: InputHandle = Get::get(&parent).unwrap();

        let mut child = parent.via(thread.line(MockLine::new)).unwrap().output();

        let output = Receiver::new();
        child.pushes(&output).unwrap();

        thread.add(child);
        std::thread::scope(|s| {
            let handle = thread.start(s);

            input.push(Message::Data(1)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(4));

            input.close().unwrap();

            let result = output.read_front();
            assert!(
                result.is_err(),
                "Expected Closed error after close propagation, got {:?}",
                result
            );

            assert!(matches!(handle.join(), Join::Ok));
        });
    }
}
