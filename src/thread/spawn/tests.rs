use crate::error::Error;
use crate::poll;
use crate::poll::graph::{Graph, GraphBuilder};
use crate::tests::support::{DEADLINE, deadline};
use crate::thread::fixtures::node;
use crate::thread::{Done, Join, NeverStarted, ThreadBundle, ThreadId};
use crate::work::{Streams, ThreadStream};
use crate::{closed, fatal};
use alloc::sync::Arc;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

crate::thread_id!(NamedThread, OtherThread);

/// A thread that picks its own name.
struct Renamed;

impl ThreadId for Renamed {
    fn name() -> &'static str {
        "enc"
    }
}

/// More stack than any OS will map: the spawn itself fails.
const IMPOSSIBLE_STACK: usize = usize::MAX / 2;

/// Records the name of the OS thread it is built on.
struct RecordName<ThreadIdType>(Arc<Mutex<Option<String>>>, PhantomData<ThreadIdType>);

impl<ThreadIdType: ThreadId> GraphBuilder<'static, ThreadIdType> for RecordName<ThreadIdType> {
    fn build(self: Box<Self>, _graph: &mut Graph<'static, ThreadIdType>) -> Result<(), Error> {
        if let Ok(mut name) = self.0.lock() {
            *name = std::thread::current().name().map(Into::into);
        }
        Ok(())
    }
}

/// A stream that records the name of the OS thread it runs on, then closes.
fn record_name<ThreadIdType: ThreadId>(
    seen: &Arc<Mutex<Option<String>>>,
) -> ThreadStream<'static, ThreadIdType> {
    let seen = seen.clone();
    node(move || {
        *seen.lock().unwrap() = std::thread::current().name().map(Into::into);
        Err(closed!())
    })
    .stream()
}

/// The name of the OS thread a `ThreadIdType` stream runs on.
fn os_name<ThreadIdType: ThreadId>() -> Option<String> {
    let seen = Arc::new(Mutex::new(None));
    let stream = record_name::<ThreadIdType>(&seen);
    std::thread::scope(|s| assert!(matches!(stream.start(s).join(), Join::Ok)));
    seen.lock().unwrap().clone()
}

#[test]
fn the_os_thread_is_named_for_its_type() {
    assert_eq!(os_name::<NamedThread>().as_deref(), Some("NamedThread"));
}

#[test]
fn a_thread_id_can_pick_its_own_name() {
    assert_eq!(os_name::<Renamed>().as_deref(), Some("enc"));
}

/// A bundle names each OS thread for its type: a stream, a configured one, and a poll thread.
#[test]
fn a_bundle_names_each_os_thread_for_its_type() {
    let _deadline = deadline(DEADLINE);
    let seen: [Arc<Mutex<Option<String>>>; 3] = Default::default();
    let plain = record_name::<NamedThread>(&seen[0]);
    let configured = record_name::<OtherThread>(&seen[1]);
    let mut polled = poll::Thread::<Renamed>::new();
    polled.add(RecordName(seen[2].clone(), PhantomData));

    let mut bundle = ThreadBundle::new();
    bundle.add(plain).add(configured.with()).add(polled);
    std::thread::scope(|s| assert!(bundle.start(s).join().errors().is_empty()));

    let names: Vec<_> = seen
        .iter()
        .map(|name| name.lock().unwrap().clone())
        .collect();
    assert_eq!(
        names,
        [Some("NamedThread"), Some("OtherThread"), Some("enc")].map(|name| name.map(String::from))
    );
}

/// Fails to build, so the poll thread exits with an error.
struct FailingBuild;

impl GraphBuilder<'static, NamedThread> for FailingBuild {
    fn build(self: Box<Self>, _: &mut Graph<'static, NamedThread>) -> Result<(), Error> {
        Err(fatal!("build failed"))
    }
}

/// A bundle hears of a poll thread's error through `on_first_error`.
#[test]
fn on_first_error_fires_for_a_bundled_poll_thread() {
    let _deadline = deadline(DEADLINE);
    let errors = Arc::new(Mutex::new(0));
    let count = errors.clone();
    let mut thread = poll::Thread::<NamedThread>::new();
    thread.add(FailingBuild);
    let mut bundle = ThreadBundle::new();
    bundle.add(thread).on_first_error(move |_| {
        if let Ok(mut count) = count.lock() {
            *count += 1;
        }
    });
    std::thread::scope(|s| drop(bundle.start(s).join()));
    assert_eq!(*errors.lock().unwrap(), 1);
}

/// The options reach the OS: a stack it can't map fails the spawn, reported by `join`.
#[test]
fn a_refused_spawn_is_reported_by_join() {
    let configured = ThreadStream::<NamedThread>::new()
        .with()
        .stack_size(IMPOSSIBLE_STACK);
    std::thread::scope(|s| {
        let Join::Error(error) = configured.start(s).join() else {
            panic!("expected the refused spawn as Join::Error");
        };
        let never_started = error.downcast_any::<NeverStarted>().unwrap();
        assert_eq!(never_started.thread, "NamedThread");
        assert!(
            never_started.reason.is_some(),
            "join carries the OS's reason"
        );
    });
}

/// Each bundled thread spawns with its own options: the configured one fails alone.
#[test]
fn a_bundle_spawns_each_thread_with_its_own_options() {
    let mut bundle = ThreadBundle::new();
    bundle
        .add(
            ThreadStream::<NamedThread>::new()
                .with()
                .stack_size(IMPOSSIBLE_STACK),
        )
        .add(ThreadStream::<OtherThread>::new());
    std::thread::scope(|s| {
        let joins = bundle.start(s).join();
        let joins: Vec<_> = joins.into_iter().collect();
        assert!(matches!(joins[..], [Join::Error(_), Join::Ok]));
    });
}

/// Records each `Done` it sees: whether it was a [NeverStarted] error.
fn recorder() -> (Arc<Mutex<Vec<bool>>>, impl FnOnce(&Done) + Send + 'static) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    let callback = move |done: &Done| {
        if let Ok(mut seen) = record.lock() {
            seen.push(matches!(done, Done::Error(e) if e.is::<NeverStarted>()));
        }
    };
    (seen, callback)
}

/// A refused spawn is still an exit: `on_done` fires once, as an error.
#[test]
fn a_poll_threads_on_done_fires_when_the_spawn_is_refused() {
    let (seen, callback) = recorder();
    let mut thread = poll::Thread::<NamedThread>::new();
    thread.on_done(callback);
    let configured = thread.with().stack_size(IMPOSSIBLE_STACK);
    std::thread::scope(|s| drop(configured.start(s)));
    assert_eq!(*seen.lock().unwrap(), vec![true]);
}

/// A bundle hears of a thread that never started through `on_first_error`.
#[test]
fn on_first_error_fires_when_a_bundled_spawn_is_refused() {
    let errors = Arc::new(Mutex::new(0));
    let count = errors.clone();
    let mut bundle = ThreadBundle::new();
    bundle
        .add(
            ThreadStream::<NamedThread>::new()
                .with()
                .stack_size(IMPOSSIBLE_STACK),
        )
        .on_first_error(move |_| {
            if let Ok(mut count) = count.lock() {
                *count += 1;
            }
        });
    std::thread::scope(|s| drop(bundle.start(s).join()));
    assert_eq!(*errors.lock().unwrap(), 1);
}

/// A generic thread type is named without its arguments, not by the last argument's segment.
#[test]
fn a_generic_thread_id_is_named_without_its_arguments() {
    struct Per<Device>(PhantomData<Device>);
    impl<Device: Send + Sync + 'static> ThreadId for Per<Device> {}
    assert_eq!(<Per<NamedThread> as ThreadId>::name(), "Per");
}

/// Flags its own drop: `on_done` promises the thread's work is gone, edges closed, by the
/// time it runs.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl<'params> GraphBuilder<'params, NamedThread> for DropFlag {
    fn build(self: Box<Self>, _graph: &mut Graph<'params, NamedThread>) -> Result<(), Error> {
        Ok(())
    }
}

/// A refused spawn drops the builders, which own its edges until built, before `on_done` runs.
#[test]
fn builders_drop_before_on_done_when_the_spawn_is_refused() {
    let dropped = Arc::new(AtomicBool::new(false));
    let seen = AtomicBool::new(false);
    let mut thread = poll::Thread::<NamedThread>::new();
    thread.add(DropFlag(dropped.clone()));
    thread.on_done(|_| seen.store(dropped.load(Ordering::SeqCst), Ordering::SeqCst));
    let configured = thread.with().stack_size(IMPOSSIBLE_STACK);
    std::thread::scope(|s| drop(configured.start(s)));
    assert!(
        seen.load(Ordering::SeqCst),
        "on_done ran with the builders alive"
    );
}

/// The message names the thread and the OS's reason, which is also the error's source.
#[test]
fn never_started_explains_itself() {
    let refused = NeverStarted {
        thread: "NamedThread",
        reason: Some(std::io::Error::other("no memory")),
    };
    let message = refused.to_string();
    assert!(
        message.contains("NamedThread") && message.contains("no memory"),
        "{message}"
    );
    let source = core::error::Error::source(&refused).map(ToString::to_string);
    assert_eq!(source.as_deref(), Some("no memory"));

    let unexplained = NeverStarted {
        thread: "NamedThread",
        reason: None,
    };
    assert!(unexplained.to_string().contains("NamedThread"));
    assert!(core::error::Error::source(&unexplained).is_none());
}
