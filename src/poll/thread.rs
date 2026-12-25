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

        // So that a `sleep` inside this node finds its timer.
        let _current = tls::ThreadLocalGuard::set(cx.timer.clone());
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
    use crate::graph::Get;
    use crate::node::line::poll::routine::tests::MockLine;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::work::DynSink;
    use crate::{Closeable, Message, Pushes, Via};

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
        let _deadline = deadline(DEADLINE);
        let mut thread = Thread::<IoThread>::new();
        let node = thread.line(MockLine::new).input().output();

        let mut input: InputHandle = Get::get(&node).unwrap();
        thread.add(node);

        let seen = Arc::new(Mutex::new(Vec::new()));
        thread.on_done(record(seen.clone()));

        std::thread::scope(|s| {
            let handle = thread.start(s);
            input.close().unwrap();
            let _ = handle.join();
        });

        assert_eq!(*seen.lock().unwrap(), vec![Observed::Close]);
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
