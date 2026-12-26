use crate::edge::deadlock::deadlock;
use crate::edge::rotate::{Rotate, Rotation};
use crate::error::Error;
use crate::fatal;
use crate::graph::{Closeable, Outlet, Pushable, Schedule, TryPush, TryPushable};
use crate::wake;

/// A message that is only halfway out. The edges before `index` have it, `index` refused it, and
/// those after it get it from `rest`, which is `None` if there are none.
struct Suspended<MessageType> {
    index: usize,
    refused: MessageType,
    rest: Option<MessageType>,
}

/// Pushes every message into all of the edges, cloning for all but the last.
///
/// When an edge is full the push stops there. The message is held and no new one is taken until
/// everyone has it. So the slowest edge sets the pace, but messages arrive in order everywhere.
///
/// If one edge is closed the push fails with `Closed`, and the edges after it don't get the
/// message. A node passes this error on and closes, so one closed edge ends the node for everyone
/// else who reads from it too.
pub struct Fanout<OutletType: Outlet> {
    edges: Vec<OutletType>,
    suspended: Option<Suspended<OutletType::Message>>,
}

/// Proof that the [Fanout] holds no message, so that we can push a new one without overtaking it.
pub struct Ready<'fanout, OutletType: Outlet> {
    fanout: &'fanout mut Fanout<OutletType>,
}

impl<OutletType> Ready<'_, OutletType>
where
    OutletType: TryPushable,
    OutletType::Message: Clone,
{
    /// Push `message` into every edge. The proof is used up, since `message` may be held after
    /// this.
    pub fn push(self, message: OutletType::Message) -> Result<Rotation, Error> {
        self.fanout.rotate_from(0, message)
    }
}

impl<OutletType: Outlet> Default for Fanout<OutletType> {
    fn default() -> Self {
        Fanout {
            edges: Vec::new(),
            suspended: None,
        }
    }
}

impl<OutletType: Outlet> Fanout<OutletType> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, edge: OutletType) {
        self.edges.push(edge);
    }

    /// The edge that refused the held message, if there is one.
    pub fn suspended(&self) -> Option<usize> {
        self.suspended.as_ref().map(|suspended| suspended.index)
    }

    /// `None` while a message is still held, so that a new one can't overtake it.
    pub fn ready(&mut self) -> Option<Ready<'_, OutletType>> {
        match self.suspended {
            Some(_) => None,
            None => Some(Ready { fanout: self }),
        }
    }

    /// This can't fail for the edge of a held message, since we only ever add edges.
    fn edge(&mut self, index: usize) -> Result<&mut OutletType, Error> {
        self.edges
            .get_mut(index)
            .ok_or_else(|| fatal!("fan-out suspended on a missing edge {}", index))
    }

    fn suspend(
        &mut self,
        index: usize,
        refused: OutletType::Message,
        rest: Option<OutletType::Message>,
    ) -> Rotation {
        self.suspended = Some(Suspended {
            index,
            refused,
            rest,
        });
        Rotation::Suspended(index)
    }
}

impl<OutletType: Outlet> Outlet for Fanout<OutletType> {
    type Message = OutletType::Message;
}

impl<OutletType: Outlet + Closeable> Closeable for Fanout<OutletType> {
    /// Closes every edge even if one of them fails, and then returns the first error. A held
    /// message is dropped.
    fn close(&mut self) -> Result<(), Error> {
        self.suspended = None;
        let mut result = Ok(());
        for edge in &mut self.edges {
            if let Err(error) = edge.close()
                && result.is_ok()
            {
                result = Err(error);
            }
        }
        result
    }
}

/// All edges get the same waker, so it is woken once the edge that refused the held message has room
/// or closes.
impl<OutletType: Outlet + Schedule> Schedule for Fanout<OutletType> {
    fn schedule(&mut self, waker: wake::Waker) {
        if let Some((last, rest)) = self.edges.split_last_mut() {
            for edge in rest {
                edge.schedule(waker.clone());
            }
            last.schedule(waker);
        }
    }
}

impl<OutletType> Fanout<OutletType>
where
    OutletType: TryPushable,
    OutletType::Message: Clone,
{
    /// Try again to deliver the held message, without blocking.
    pub fn retry(&mut self) -> Result<Rotation, Error> {
        let Some(suspended) = self.suspended.take() else {
            return Ok(Rotation::Complete);
        };
        let edge = self.edge(suspended.index)?;
        match edge.try_push(suspended.refused)?.refused() {
            None => self.rotate_rest(suspended.index, suspended.rest),
            Some(refused) => Ok(self.suspend(suspended.index, refused, suspended.rest)),
        }
    }

    fn rotate_rest(
        &mut self,
        index: usize,
        rest: Option<OutletType::Message>,
    ) -> Result<Rotation, Error> {
        match rest {
            Some(message) => self.rotate_from(index + 1, message),
            None => Ok(Rotation::Complete),
        }
    }

    fn rotate_from(
        &mut self,
        from: usize,
        message: OutletType::Message,
    ) -> Result<Rotation, Error> {
        let Some((last, rest)) = self
            .edges
            .get_mut(from..)
            .and_then(|edges| edges.split_last_mut())
        else {
            return Ok(Rotation::Complete);
        };
        let last_index = from + rest.len();
        for (offset, edge) in rest.iter_mut().enumerate() {
            // Only the clone is refused, and we keep the original for the edges after this one.
            if let Some(refused) = edge.try_push(message.clone())?.refused() {
                return Ok(self.suspend(from + offset, refused, Some(message)));
            }
        }
        match last.try_push(message)?.refused() {
            None => Ok(Rotation::Complete),
            Some(refused) => Ok(self.suspend(last_index, refused, None)),
        }
    }
}

impl<OutletType> Rotate for Fanout<OutletType>
where
    OutletType: TryPushable + Schedule + Closeable,
    OutletType::Message: Clone,
{
    fn suspended(&self) -> Option<usize> {
        Fanout::suspended(self)
    }

    fn retry(&mut self) -> Result<Rotation, Error> {
        Fanout::retry(self)
    }

    fn rotate(&mut self, message: OutletType::Message) -> Result<Rotation, Error> {
        // Pushing now would overtake the held message.
        let Some(ready) = self.ready() else {
            return Err(fatal!("output pushed past a held message"));
        };
        ready.push(message)
    }
}

impl<OutletType> Fanout<OutletType>
where
    OutletType: TryPushable + Pushable,
    OutletType::Message: Clone,
{
    /// Try again to deliver the held message, and block if we have to. A block is logged under
    /// `node`.
    ///
    /// `Full` means that the consumer has taken something since last time, so we yield and let it
    /// carry on. `Stuck` means that it hasn't, and since yielding again would only spin we block.
    pub fn resume(&mut self, node: &str) -> Result<Rotation, Error> {
        let Some(suspended) = self.suspended.take() else {
            return Ok(Rotation::Complete);
        };
        let edge = self.edge(suspended.index)?;
        match edge.try_push(suspended.refused)? {
            TryPush::Pushed => {}
            TryPush::Full(refused) => {
                return Ok(self.suspend(suspended.index, refused, suspended.rest));
            }
            TryPush::Stuck(refused) => {
                deadlock(node, suspended.index, || edge.push(refused))?;
            }
        }
        // We don't block on the later edges, so one of them may refuse the message again.
        self.rotate_rest(suspended.index, suspended.rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Trackable;
    use crate::edge::sync::Receiver;
    use crate::edge::sync::tests::{join_within, wait_until};
    use crate::error::ErrorKind;
    use crate::graph::Receivable;
    use crate::graph::tests::{Counted, FailingClose};
    use crate::message::Message;
    use crate::poll;
    use crate::poll::sink::mock::ScheduleOnly;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::wake::mock::{noop_local_waker, noop_waker};
    use crate::work::DynSink;
    use alloc::sync::Arc;
    use core::num::NonZeroUsize;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    type Signal = Trackable<&'static str>;

    const NODE: &str = "test";

    /// One receiver per bound (`None` is unbounded) and a fan-out over their senders.
    fn fan<D: Clone + Send + 'static>(
        bounds: &[Option<usize>],
    ) -> (
        Fanout<Box<DynSink<'static, Message<D>>>>,
        Vec<Receiver<Message<D>>>,
    ) {
        let receivers: Vec<Receiver<Message<D>>> = bounds
            .iter()
            .map(|bound| match bound.and_then(NonZeroUsize::new) {
                Some(bound) => Receiver::bounded(bound),
                None => Receiver::new(),
            })
            .collect();
        let mut fanout: Fanout<Box<DynSink<'static, Message<D>>>> = Fanout::new();
        for receiver in &receivers {
            fanout.add(Box::new(receiver.sender()));
        }
        (fanout, receivers)
    }

    fn clones_for(outputs: usize) -> usize {
        let clones = Arc::new(AtomicUsize::new(0));
        let (mut fanout, receivers) = fan::<Counted>(&vec![None; outputs]);
        let rotation = fanout
            .ready()
            .unwrap()
            .push(Message::Data(Counted(clones.clone())))
            .unwrap();
        assert_eq!(rotation, Rotation::Complete);
        for receiver in &receivers {
            assert!(matches!(receiver.poll().unwrap(), Some(Message::Data(_))));
        }
        clones.load(Ordering::Relaxed)
    }

    #[test]
    fn clones_all_but_last() {
        assert_eq!(clones_for(0), 0);
        assert_eq!(clones_for(1), 0);
        assert_eq!(clones_for(3), 2);
    }

    #[test]
    fn suspension_adds_no_clones() {
        let clones = Arc::new(AtomicUsize::new(0));
        let (mut fanout, receivers) = fan::<Counted>(&[None, Some(1), None]);
        // Fill the middle edge with an uncounted message.
        let filler = Counted(Arc::new(AtomicUsize::new(0)));
        receivers[1]
            .sender()
            .push_back(Message::Data(filler))
            .unwrap();

        let rotation = fanout
            .ready()
            .unwrap()
            .push(Message::Data(Counted(clones.clone())))
            .unwrap();
        assert_eq!(rotation, Rotation::Suspended(1));
        receivers[1].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);

        // Same as an unsuspended rotation over three edges.
        assert_eq!(clones.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn refusal_suspends_at_the_refusing_edge() {
        let (mut fanout, receivers) = fan::<usize>(&[None, Some(1), None]);
        receivers[1].sender().push_back(Message::Data(0)).unwrap();

        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(1)
        );
        assert_eq!(fanout.suspended(), Some(1));
        assert_eq!(receivers[0].poll().unwrap(), Some(Message::Data(7)));
        // Nothing past the refusal yet.
        assert_eq!(receivers[2].poll().unwrap(), None);
    }

    #[test]
    fn not_ready_while_suspended() {
        let (mut fanout, receivers) = fan::<usize>(&[Some(1)]);
        receivers[0].sender().push_back(Message::Data(0)).unwrap();
        assert!(fanout.ready().is_some());
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(1)).unwrap(),
            Rotation::Suspended(0)
        );
        assert!(fanout.ready().is_none());

        // The held message goes out, then the fan-out is ready again.
        receivers[0].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
        assert_eq!(receivers[0].poll().unwrap(), Some(Message::Data(1)));
        assert!(fanout.ready().is_some());
    }

    #[test]
    fn retry_never_blocks_on_stuck() {
        let (mut fanout, receivers) = fan::<usize>(&[Some(1)]);
        receivers[0].sender().push_back(Message::Data(0)).unwrap();
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(1)).unwrap(),
            Rotation::Suspended(0)
        );

        // No progress since the refusal: the edge answers `Stuck`, and retry still returns.
        let retrier = thread::spawn(move || fanout.retry().map(|rotation| (fanout, rotation)));
        let (fanout, rotation) = join_within(retrier).unwrap();
        assert_eq!(rotation, Rotation::Suspended(0));
        assert_eq!(fanout.suspended(), Some(0));
    }

    #[test]
    fn resume_blocks_on_stuck_until_a_pop_then_finishes() {
        let (mut fanout, receivers) = fan::<usize>(&[Some(1), None]);
        // Kept alive: dropping the last sender would close the edge.
        let filler = receivers[0].sender();
        filler.push_back(Message::Data(0)).unwrap();
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(0)
        );

        let resumer = thread::spawn(move || fanout.resume(NODE).map(|rotation| (fanout, rotation)));
        wait_until(|| receivers[0].producers_waiting() == 1);
        assert_eq!(receivers[0].poll().unwrap(), Some(Message::Data(0)));

        let (_fanout, rotation) = join_within(resumer).unwrap();
        assert_eq!(rotation, Rotation::Complete);
        assert_eq!(receivers[0].poll().unwrap(), Some(Message::Data(7)));
        // The rotation carried on past the blocked edge.
        assert_eq!(receivers[1].poll().unwrap(), Some(Message::Data(7)));
    }

    #[test]
    fn closed_edge_errors_without_suspending() {
        for closed in 0..3 {
            let (mut fanout, mut receivers) = fan::<usize>(&[None, None, None]);
            drop(receivers.remove(closed));

            let error = fanout.ready().unwrap().push(Message::Data(7)).unwrap_err();
            assert!(error.is_closed());
            assert_eq!(fanout.suspended(), None);
            // Those before the closed edge got it, and those after it never did.
            for (index, receiver) in receivers.iter().enumerate() {
                let expected = (index < closed).then_some(Message::Data(7));
                assert_eq!(receiver.poll().unwrap(), expected);
            }
        }
    }

    /// The edge that refused the message closes, and then we try again.
    #[test]
    fn a_held_message_for_a_closed_edge_errors_and_is_dropped() {
        for again in [Fanout::retry, |fanout: &mut Fanout<_>| fanout.resume(NODE)] {
            let (mut fanout, mut receivers) = fan::<usize>(&[Some(1), None]);
            receivers[0].sender().push_back(Message::Data(0)).unwrap();
            assert_eq!(
                fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
                Rotation::Suspended(0)
            );
            drop(receivers.remove(0));

            assert!(again(&mut fanout).unwrap_err().is_closed());
            assert_eq!(fanout.suspended(), None);
            assert_eq!(receivers[0].poll().unwrap(), None);
        }
    }

    /// Suspend at edge 1, drain it, and retry: the rotation must suspend again at `expected`,
    /// a later edge, and after draining that one deliver exactly one copy everywhere.
    fn suspends_again_after_retry(bounds: &[Option<usize>], expected: usize) {
        let (mut fanout, receivers) = fan::<usize>(bounds);
        // Kept alive: dropping the last sender would close the edge.
        let fillers: Vec<_> = receivers.iter().map(|receiver| receiver.sender()).collect();
        fillers[1].push_back(Message::Data(0)).unwrap();
        fillers[expected].push_back(Message::Data(0)).unwrap();

        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(1)
        );
        receivers[1].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Suspended(expected));
        receivers[expected].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);

        for receiver in &receivers {
            assert_eq!(receiver.poll().unwrap(), Some(Message::Data(7)));
            assert_eq!(receiver.poll().unwrap(), None);
        }
    }

    #[test]
    fn middle_edge_suspends_after_retry() {
        suspends_again_after_retry(&[None, Some(1), Some(1), None], 2);
    }

    #[test]
    fn last_edge_suspends_after_retry() {
        suspends_again_after_retry(&[None, Some(1), Some(1)], 2);
    }

    #[test]
    fn resume_yields_on_full_and_keeps_the_later_edges() {
        for full in 0..3 {
            let mut bounds = [None; 3];
            bounds[full] = Some(1);
            let (mut fanout, receivers) = fan::<usize>(&bounds);
            let other = receivers[full].sender();
            other.push_back(Message::Data(0)).unwrap();
            assert_eq!(
                fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
                Rotation::Suspended(full)
            );

            // The consumer took something but another producer refilled the edge: `Full`, so we
            // don't block, and the later edges are still owed their copy.
            receivers[full].poll().unwrap();
            other.push_back(Message::Data(0)).unwrap();
            let resumer =
                thread::spawn(move || fanout.resume(NODE).map(|rotation| (fanout, rotation)));
            let (mut fanout, rotation) = join_within(resumer).unwrap();
            assert_eq!(rotation, Rotation::Suspended(full));
            receivers[full].poll().unwrap();
            assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
            for receiver in &receivers {
                assert_eq!(receiver.poll().unwrap(), Some(Message::Data(7)));
            }
        }
    }

    #[test]
    fn retry_refused_again_still_owes_the_later_edges() {
        let (mut fanout, receivers) = fan::<usize>(&[None, Some(1), None]);
        let filler = receivers[1].sender();
        filler.push_back(Message::Data(0)).unwrap();
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(1)
        );

        // Nothing drained: refused again, and edge 2 still waits for its copy.
        assert_eq!(fanout.retry().unwrap(), Rotation::Suspended(1));
        assert_eq!(receivers[2].poll().unwrap(), None);
        receivers[1].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
        assert_eq!(receivers[1].poll().unwrap(), Some(Message::Data(7)));
        assert_eq!(receivers[2].poll().unwrap(), Some(Message::Data(7)));
    }

    #[test]
    fn close_drops_a_held_message() {
        let (mut fanout, receivers) = fan::<usize>(&[Some(1), None]);
        let filler = receivers[0].sender();
        filler.push_back(Message::Data(0)).unwrap();
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(0)
        );

        fanout.close().unwrap();
        assert_eq!(fanout.suspended(), None);
        // Nothing to deliver: a retry completes at once, and neither edge ever gets it.
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
        assert_eq!(receivers[0].poll().unwrap(), Some(Message::Data(0)));
        drop(filler);
        assert!(receivers[0].poll().unwrap_err().is_closed());
        assert!(receivers[1].poll().unwrap_err().is_closed());
    }

    #[test]
    fn close_while_blocked_errors_without_suspending() {
        let _deadline = deadline(DEADLINE);
        let (mut fanout, mut receivers) = fan::<usize>(&[Some(1), None]);
        let filler = receivers[0].sender();
        filler.push_back(Message::Data(0)).unwrap();
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(7)).unwrap(),
            Rotation::Suspended(0)
        );

        // Hands the fan-out back even on error: dropping it would close the later edge.
        let resumer = thread::spawn(move || {
            let result = fanout.resume(NODE);
            (fanout, result)
        });
        wait_until(|| receivers[0].producers_waiting() == 1);
        drop(receivers.remove(0));

        let (fanout, result) = join_within(resumer);
        assert!(matches!(result.unwrap_err().kind, ErrorKind::Closed));
        assert_eq!(fanout.suspended(), None);
        assert_eq!(receivers[0].poll().unwrap(), None);
    }

    #[test]
    fn close_closes_every_edge_and_returns_the_first_error() {
        let receiver = Receiver::<Message<usize>>::new();
        let mut fanout: Fanout<Box<DynSink<'static, Message<usize>>>> = Fanout::new();
        fanout.add(Box::new(FailingClose("first")));
        fanout.add(Box::new(FailingClose("second")));
        fanout.add(Box::new(receiver.sender()));

        let error = fanout.close().unwrap_err();
        assert!(matches!(error.kind, ErrorKind::Fatal(message) if message == "first"));
        // The edge after both failures was still closed.
        assert!(matches!(
            receiver.poll().unwrap_err().kind,
            ErrorKind::Closed
        ));
    }

    /// A concrete, same-thread edge: no boxing, no `Pushable`.
    #[test]
    fn retry_on_a_concrete_poll_edge() {
        let (sender, mut receiver) =
            poll::edge::channel::<Message<usize, Signal>>(noop_local_waker(), NonZeroUsize::new(1));
        let mut fanout = Fanout::new();
        fanout.add(sender);
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(1)).unwrap(),
            Rotation::Complete
        );
        assert_eq!(
            fanout.ready().unwrap().push(Message::Data(2)).unwrap(),
            Rotation::Suspended(0)
        );
        assert_eq!(fanout.retry().unwrap(), Rotation::Suspended(0));
        assert_eq!(receiver.try_recv().unwrap(), Some(Message::Data(1)));
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
        assert_eq!(receiver.try_recv().unwrap(), Some(Message::Data(2)));
    }

    /// Boxed poll sinks rotate and retry like work sinks.
    #[test]
    fn retry_on_boxed_poll_sinks() {
        let receivers = [
            Receiver::<Message<usize>>::new(),
            Receiver::bounded(NonZeroUsize::MIN),
        ];
        // Kept alive: dropping the last sender would close the edge.
        let filler = receivers[1].sender();
        filler.push_back(Message::Data(0)).unwrap();
        let mut fanout: Fanout<Box<poll::DynSink<'static, Message<usize>>>> = Fanout::new();
        for receiver in &receivers {
            fanout.add(Box::new(receiver.sender()));
        }
        let rotation = fanout.rotate(Message::Data(7)).unwrap();
        assert_eq!(rotation, Rotation::Suspended(1));
        assert!(rotation.is_suspended());
        // A new message can't overtake the held one, and doesn't replace it either.
        assert!(fanout.rotate(Message::Data(8)).is_err());
        receivers[1].poll().unwrap();
        assert_eq!(fanout.retry().unwrap(), Rotation::Complete);
        for receiver in &receivers {
            assert_eq!(receiver.poll().unwrap(), Some(Message::Data(7)));
            assert_eq!(receiver.poll().unwrap(), None);
        }
    }

    #[test]
    fn schedule_binds_every_edge_once() {
        let edges = [
            ScheduleOnly::default(),
            ScheduleOnly::default(),
            ScheduleOnly::default(),
        ];
        let mut fanout = Fanout::new();
        for edge in &edges {
            fanout.add(edge.clone());
        }
        Schedule::schedule(&mut fanout, noop_waker());
        for edge in &edges {
            assert_eq!(edge.schedules.load(Ordering::SeqCst), 1);
        }
    }

    fn _assert_send_sync() {
        fn require_send_sync<T: Send + Sync>() {}
        require_send_sync::<Fanout<Box<DynSink<'static, Message<usize>>>>>();
        require_send_sync::<Ready<'static, Box<DynSink<'static, Message<usize>>>>>();
    }
}
