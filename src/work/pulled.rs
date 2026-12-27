use crate::edge::fanout::Fanout;
use crate::error::Error;
use crate::graph::{self, Add, Edge, Out, Outputs};
use crate::pull::Pullable;
use crate::thread::Threaded;
use crate::work::{DynSink, Workable};
use core::any::type_name;

/// [`Pulled`] lets a [Pullable] chain live in a work graph. Every time it is worked it pulls one
/// message and pushes it on.
///
/// ```ignore
/// let frontend = root.then(Framer::new()).then(Mel::new());
/// let model = work::Pulled::of(frontend).via(model)?;
/// ```
#[must_use = "a node does nothing until owned (`via` / `schedules`) or added to a thread"]
pub struct Pulled<'params, PullableType: Pullable> {
    pullable: PullableType,
    /// A refused message waits here, and nothing new is pulled until it is delivered.
    outputs: Fanout<Box<DynSink<'params, PullableType::Message>>>,
}

impl<'params, PullableType: Pullable> Pulled<'params, PullableType> {
    pub fn of(pullable: PullableType) -> Self {
        Pulled {
            pullable,
            outputs: Fanout::default(),
        }
    }
}

impl<PullableType: Pullable> graph::Node for Pulled<'_, PullableType> {}

impl<PullableType: Pullable> Threaded for Pulled<'_, PullableType> {
    type ThreadId = PullableType::ThreadId;
}

impl<PullableType: Pullable> Edge<Out> for Pulled<'_, PullableType> {
    type Message = PullableType::Message;
}

impl<PullableType> Workable for Pulled<'_, PullableType>
where
    PullableType: Pullable,
    PullableType::Message: Clone,
{
    /// One message per round. We never pull while an output still waits for a message, since a pull
    /// runs the whole chain and its result would have nowhere to go.
    ///
    /// The outputs aren't closed when the chain closes. They are dropped together with the node,
    /// and a node they push into closes once all of its producers are gone.
    fn work(&mut self) -> Result<(), Error> {
        let Some(ready) = self.outputs.ready() else {
            // We are done for this round even if it was delivered. A pull may block on the source,
            // and the owner already has this message to work with.
            let _ = self.outputs.resume(type_name::<PullableType>())?;
            return Ok(());
        };
        // A refused message stays in the fan-out, and the next round resumes it.
        let _ = ready.push(self.pullable.pull()?)?;
        Ok(())
    }
}

impl<'params, PullableType: Pullable> Add<<Self as Outputs>::Sink>
    for Pulled<'params, PullableType>
{
    fn add(&mut self, sink: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.outputs.add(sink);
        Ok(())
    }
}

impl<'params, PullableType: Pullable> Outputs for Pulled<'params, PullableType> {
    type Sink = DynSink<'params, Self::Message>;
}

#[cfg(test)]
mod tests {
    use crate::edge::sync::Receiver;
    use crate::edge::sync::tests::{join_within, wait_until};
    use crate::error::Error;
    use crate::graph::{Add, Pushable};
    use crate::node::line::routine::tests::{MockLine, MockWaitLine};
    use crate::pull::WriterBuffer;
    use crate::signal::Origin;
    use crate::thread::Threaded;
    use crate::work::{self, DynSink, Line, Workable};
    use crate::{
        DefaultThread, Message, Pullable, Pushes, Reads, Trackable, Via, Writes, closed, fatal,
    };
    use alloc::sync::Arc;
    use core::num::NonZeroUsize;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    type TestSignal = Trackable<&'static str>;

    /// Pulls 0, 1, 2, … and counts its pulls.
    struct Counter {
        next: usize,
        pulls: Arc<AtomicUsize>,
    }

    impl Threaded for Counter {
        type ThreadId = DefaultThread;
    }

    impl Pullable for Counter {
        type Message = Message<usize, TestSignal>;

        fn pull(&mut self) -> Result<Message<usize, TestSignal>, Error> {
            self.pulls.fetch_add(1, Ordering::Relaxed);
            self.next += 1;
            Ok(Message::Data(self.next - 1))
        }
    }

    fn counter() -> (Counter, Arc<AtomicUsize>) {
        let pulls = Arc::new(AtomicUsize::new(0));
        let counter = Counter {
            next: 0,
            pulls: pulls.clone(),
        };
        (counter, pulls)
    }

    /// Maps a counter's `n` to `2n + offset`, so two counters stay distinguishable.
    struct Tag<P> {
        parent: P,
        offset: usize,
    }

    impl<P: Threaded> Threaded for Tag<P> {
        type ThreadId = P::ThreadId;
    }

    impl<P, SignalType> Pullable for Tag<P>
    where
        P: Pullable<Message = Message<usize, SignalType>>,
        SignalType: Origin + Send + Sync,
    {
        type Message = Message<usize, SignalType>;

        fn pull(&mut self) -> Result<Message<usize, SignalType>, Error> {
            Ok(match self.parent.pull()? {
                Message::Data(n) => Message::Data(2 * n + self.offset),
                other => other,
            })
        }
    }

    #[test]
    fn two_pulled_parents_share_a_bounded_owner() {
        let (a, a_pulls) = counter();
        let (b, b_pulls) = counter();
        let line = Line::builder()
            .bounded(NonZeroUsize::MIN)
            .build(MockWaitLine::new(1));
        // `a` yields evens, `b` odds. Whoever pushes second is refused (`Full`) every round.
        let line = work::Pulled::of(Tag {
            parent: a,
            offset: 0,
        })
        .via(line)
        .unwrap();
        let line = work::Pulled::of(Tag {
            parent: b,
            offset: 1,
        })
        .via(line)
        .unwrap();
        let mut reader = line.reader().unwrap();

        // A parent blocking on the owner's input, filled by its sibling, would deadlock here.
        let reading = thread::spawn(move || {
            (0..100)
                .map(|_| reader.read().unwrap().data().unwrap())
                .collect::<Vec<usize>>()
        });
        let got = join_within(reading);

        // Both progressed, each in order, nothing lost or duplicated.
        let (evens, odds): (Vec<usize>, Vec<usize>) = got.iter().partition(|n| *n % 2 == 0);
        assert_eq!(evens, (0..evens.len()).map(|n| 2 * n).collect::<Vec<_>>());
        assert_eq!(odds, (0..odds.len()).map(|n| 2 * n + 1).collect::<Vec<_>>());
        assert!(evens.len() >= 40 && odds.len() >= 40, "{got:?}");
        // Every pull is delivered or held, at most one held per parent.
        let pulls = a_pulls.load(Ordering::Relaxed) + b_pulls.load(Ordering::Relaxed);
        assert!((100..=102).contains(&pulls), "{pulls} pulls for 100 reads");
    }

    #[test]
    fn suspended_pulled_does_not_pull() {
        let (counter, pulls) = counter();
        let mut pulled = work::Pulled::of(counter);
        let side = Receiver::<Message<usize>>::bounded(NonZeroUsize::MIN);
        let edge: Box<DynSink<'static, Message<usize>>> = Box::new(side.sender());
        Add::add(&mut pulled, edge).unwrap();

        pulled.work().unwrap();
        // Refused with `Full`: yields, holding message 1.
        pulled.work().unwrap();
        assert_eq!(pulls.load(Ordering::Relaxed), 2);

        // `Stuck`: this round blocks until a pop, and delivers the held message without pulling.
        let working = thread::spawn(move || pulled.work().map(|()| pulled));
        wait_until(|| side.producers_waiting() == 1);
        assert_eq!(side.poll().unwrap(), Some(Message::Data(0)));
        let mut pulled = join_within(working).unwrap();
        assert_eq!(pulls.load(Ordering::Relaxed), 2);
        assert_eq!(side.poll().unwrap(), Some(Message::Data(1)));

        // Delivered: the next round pulls again.
        pulled.work().unwrap();
        assert_eq!(pulls.load(Ordering::Relaxed), 3);
        assert_eq!(side.poll().unwrap(), Some(Message::Data(2)));
    }

    #[test]
    fn pulled_chain_fans_out_to_owned_and_pushed_children() {
        let buffer = WriterBuffer::new();
        let mut writer = buffer.writer().unwrap();

        let mut pulled = work::Pulled::of(buffer.then(MockLine::new()));
        let other = Line::of(MockLine::new());
        pulled.pushes(&other).unwrap();

        let line = pulled.via(Line::of(MockLine::new())).unwrap();

        let mut reader = line.reader().unwrap();
        let mut other_reader = other.reader().unwrap();

        writer.push(Message::Data(1)).unwrap();

        // 1 → pull MockLine 2 → work MockLine 4, on both branches.
        assert_eq!(reader.read().unwrap(), Message::Data(4));
        assert_eq!(other_reader.read().unwrap(), Message::Data(4));
    }

    /// A chain that never has a message, only this error.
    struct Broken(fn() -> Error);

    impl Threaded for Broken {
        type ThreadId = DefaultThread;
    }

    impl Pullable for Broken {
        type Message = Message<usize, TestSignal>;

        fn pull(&mut self) -> Result<Message<usize, TestSignal>, Error> {
            Err((self.0)())
        }
    }

    /// We read the error of the chain as it was, so a failure doesn't look like a close.
    #[test]
    fn a_broken_chain_comes_out_of_the_read() {
        for (error, closed) in [
            (Broken(|| closed!()), true),
            (Broken(|| fatal!("broken")), false),
        ] {
            let line = work::Pulled::of(error.then(MockLine::new()))
                .via(Line::of(MockLine::new()))
                .unwrap();
            let error = line.reader().unwrap().read().unwrap_err();
            assert_eq!(error.is_closed(), closed, "{error}");
        }
    }

    #[test]
    fn pulled_close_closes_children() {
        let buffer = WriterBuffer::new();
        let writer = buffer.writer().unwrap();

        let line = work::Pulled::of(buffer)
            .via(Line::of(MockLine::new()))
            .unwrap();
        let mut reader = line.reader().unwrap();

        drop(writer);

        assert!(reader.read().unwrap_err().is_closed());
    }
}
