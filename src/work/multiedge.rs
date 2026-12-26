use crate::closed;
pub use crate::edge::sync::State;
use crate::edge::waking::Receiver;
use crate::error::Error;
use crate::wake::Parker;

/// Block until one of the edges has data. `Closed` when none of them can get any more.
///
/// Every edge must wake `parker`, otherwise we sleep through its messages.
pub(crate) fn wait_any(parker: &Parker, edges: &[&dyn Awaitable]) -> Result<(), Error> {
    loop {
        let mut idle = false;
        for edge in edges {
            match edge.state()? {
                State::Ready => return Ok(()),
                State::Idle => idle = true,
                State::Exhausted => {}
            }
        }
        if !idle {
            return Err(closed!());
        }
        parker.park();
    }
}

/// An edge that [wait_any] can wait on.
pub(crate) trait Awaitable {
    fn state(&self) -> Result<State, Error>;
}

impl<MessageType> Awaitable for Receiver<MessageType> {
    fn state(&self) -> Result<State, Error> {
        Receiver::state(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::sync::tests::{join_within, wait_until};
    use crate::edge::waking::Sender;
    use crate::message::Message;
    use std::thread::{self, JoinHandle};

    type Msg = Message<usize, &'static str>;

    /// Two edges of one parker, with a sender each.
    fn pair() -> (Parker, [Receiver<Msg>; 2], [Sender<Msg>; 2]) {
        let parker = Parker::new();
        let edges = [(); 2].map(|()| Receiver::new(parker.waker(), None));
        let senders = [edges[0].sender(), edges[1].sender()];
        (parker, edges, senders)
    }

    /// Waits on its own thread, so that a wait which never ends fails instead of hanging.
    fn wait(
        parker: Parker,
        edges: [Receiver<Msg>; 2],
    ) -> JoinHandle<(Result<(), Error>, [Receiver<Msg>; 2])> {
        thread::spawn(move || (wait_any(&parker, &[&edges[0], &edges[1]]), edges))
    }

    #[test]
    fn wait_any_returns_when_either_edge_has_data() {
        for side in 0..2 {
            let (parker, edges, senders) = pair();
            senders[side].push_back(Message::Data(1)).unwrap();
            let (result, edges) = join_within(wait(parker, edges));
            result.unwrap();
            assert_eq!(edges[side].poll().unwrap(), Some(Message::Data(1)));
        }
    }

    #[test]
    fn wait_any_sleeps_until_either_edge_gets_data() {
        for side in 0..2 {
            let (parker, edges, senders) = pair();
            let parked = parker.parked_probe();
            let waiter = wait(parker, edges);
            wait_until(parked);
            senders[side].push_back(Message::Data(2)).unwrap();
            let (result, edges) = join_within(waiter);
            result.unwrap();
            assert_eq!(edges[side].poll().unwrap(), Some(Message::Data(2)));
        }
    }

    #[test]
    fn wait_any_closed_without_producers() {
        let parker = Parker::new();
        let edges = [(); 2].map(|()| Receiver::new(parker.waker(), None));
        assert!(join_within(wait(parker, edges)).0.unwrap_err().is_closed());
    }

    #[test]
    fn wait_any_waits_when_one_edge_has_already_closed() {
        for closed in 0..2 {
            let (parker, edges, senders) = pair();
            let mut senders = senders.map(Some);
            senders[closed] = None;
            let parked = parker.parked_probe();
            let waiter = wait(parker, edges);
            wait_until(|| parked() || waiter.is_finished());
            assert!(!waiter.is_finished());
            drop(senders);
            assert!(join_within(waiter).0.unwrap_err().is_closed());
        }
    }

    /// One edge closing leaves us waiting on the other, until that one closes too or has data.
    #[test]
    fn wait_any_waits_for_the_last_open_edge() {
        for push in [false, true] {
            let (parker, edges, [first, last]) = pair();
            let parked = parker.parked_probe();
            let waiter = wait(parker, edges);
            wait_until(&parked);
            // Wakes it, and it goes back to sleep.
            drop(first);
            wait_until(|| parked() || waiter.is_finished());
            assert!(!waiter.is_finished());

            if push {
                last.push_back(Message::Flush("f")).unwrap();
            }
            drop(last);
            let (result, edges) = join_within(waiter);
            if push {
                result.unwrap();
                assert_eq!(edges[1].poll().unwrap(), Some(Message::Flush("f")));
            } else {
                assert!(result.unwrap_err().is_closed());
            }
        }
    }
}
