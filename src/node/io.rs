use crate::error::Error;
use crate::message::Message;
use crate::signal::{Origin, Trackable};
use core::ops::RangeBounds;

/// Read until our marker comes out the other end, and return the data in front of it.
///
/// If the graph has a fork or a cycle there can be copies of the marker still on their way when the
/// first one comes out. `handles` is how many may be alive, ours included, for us to call it done.
pub(super) fn collect_marked<DataType, OriginType: Origin>(
    mut read: impl FnMut() -> Result<Message<DataType, Trackable<OriginType>>, Error>,
    trackable: &Trackable<OriginType>,
    handles: impl RangeBounds<usize>,
) -> Result<Vec<DataType>, Error> {
    let mut datas = Vec::new();
    loop {
        match read()? {
            Message::Data(data) => datas.push(data),
            Message::Marker(back)
                if back == *trackable && handles.contains(&trackable.active()) =>
            {
                return Ok(datas);
            }
            _ => (),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::closed;
    use crate::graph::{Closeable, Outlet, Pushable, TryPush, TryPushable};
    use crate::node::{BifurcationIo, BiunionIo, LineIo};
    use crate::reader::Reader;
    use crate::thread::DefaultThread;
    use crate::thread::fixtures::{self, fails};
    use alloc::collections::VecDeque;
    use alloc::rc::Rc;
    use core::cell::{Cell, RefCell};

    type Msg = Message<usize, Trackable<&'static str>>;

    /// Both ends of a graph with forks. The signal we push comes out three times, with data and
    /// somebody else's signals in between. Only a Flush makes the graph give the 2 that it holds.
    #[derive(Clone, Default)]
    struct Graph {
        messages: Rc<RefCell<VecDeque<Msg>>>,
        closes: Rc<Cell<usize>>,
    }

    impl Outlet for Graph {
        type Message = Msg;
    }

    impl Pushable for Graph {
        fn push(&mut self, signal: Msg) -> Result<(), Error> {
            let mut messages = self.messages.borrow_mut();
            messages.push_back(Message::Data(1));
            if let Message::Flush(_) = signal {
                messages.push_back(Message::Data(2));
            }
            messages.extend([
                signal.clone(),
                Message::Data(3),
                signal.clone(),
                Message::Marker("other".into()),
                Message::Flush("other".into()),
                Message::Data(4),
                signal,
            ]);
            Ok(())
        }
    }

    impl TryPushable for Graph {
        fn try_push(&mut self, signal: Msg) -> Result<TryPush<Msg>, Error> {
            self.push(signal).map(|()| TryPush::Pushed)
        }
    }

    impl Closeable for Graph {
        fn close(&mut self) -> Result<(), Error> {
            self.closes.set(self.closes.get() + 1);
            Ok(())
        }
    }

    impl Reader for Graph {
        type Message = Msg;

        /// Fails when there is nothing, where a real graph would wait.
        fn read(&mut self) -> Result<Msg, Error> {
            self.poll()?.ok_or_else(|| closed!())
        }

        fn poll(&mut self) -> Result<Option<Msg>, Error> {
            Ok(self.messages.borrow_mut().pop_front())
        }
    }

    /// We get all of the data up to the last copy of our own signal. A bifurcation stops one copy
    /// before that, since it counts on one going to the side that we don't read.
    #[test]
    fn a_flush_or_mark_returns_the_data_up_to_the_last_copy() {
        let idle = Graph::default;
        let node = || fixtures::node::<DefaultThread>(fails);

        let graph = Graph::default();
        let mut io = LineIo::new(graph.clone(), graph.clone());
        assert_eq!(io.flush("ours").unwrap(), [1, 2, 3, 4]);
        assert_eq!(io.mark("ours").unwrap(), [1, 3, 4]);

        let mut io = BiunionIo::new(graph.clone(), idle(), graph.clone());
        assert_eq!(io.left_mark("ours").unwrap(), [1, 3, 4]);
        let mut io = BiunionIo::new(idle(), graph.clone(), graph.clone());
        assert_eq!(io.right_mark("ours").unwrap(), [1, 3, 4]);

        let mut io = BifurcationIo::new(graph.clone(), graph, idle(), node());
        assert_eq!(io.left_mark("ours").unwrap(), [1, 3]);
        let graph = Graph::default();
        let mut io = BifurcationIo::new(graph.clone(), idle(), graph, node());
        assert_eq!(io.right_mark("ours").unwrap(), [1, 3]);
    }

    /// Data that is cut off by a close must not look complete.
    #[test]
    fn a_flush_or_mark_that_never_comes_back_is_an_error() {
        let out = Graph::default();
        let mut io = LineIo::new(Graph::default(), out.clone());
        out.messages.borrow_mut().push_back(Message::Data(1));
        assert!(io.flush("f").unwrap_err().is_closed());
        out.messages.borrow_mut().push_back(Message::Data(1));
        assert!(io.mark("m").unwrap_err().is_closed());
    }

    /// Closing an `Io` closes each of its inputs, and so does dropping it.
    #[test]
    fn a_closed_or_dropped_io_closes_its_inputs() {
        let (left, right, out) = (Graph::default(), Graph::default(), Graph::default());
        let node = fixtures::node::<DefaultThread>(fails);
        let closes = || (left.closes.take(), right.closes.take());

        // Each of them is dropped right after the close.
        LineIo::new(left.clone(), out.clone()).close().unwrap();
        assert_eq!(closes(), (2, 0));
        BiunionIo::new(left.clone(), right.clone(), out.clone())
            .close()
            .unwrap();
        assert_eq!(closes(), (2, 2));
        BifurcationIo::new(left.clone(), out.clone(), out, node)
            .close()
            .unwrap();
        assert_eq!(closes(), (2, 0));
    }

    #[test]
    fn a_side_that_runs_out_ends_with_the_nodes_error() {
        let idle = Graph::default;
        let node = fixtures::node::<DefaultThread>(fails);
        let mut io = BifurcationIo::new(idle(), idle(), idle(), node);
        for error in [io.left_read().unwrap_err(), io.right_read().unwrap_err()] {
            assert!(error.to_string().contains("work failed"), "{error}");
        }
    }
}
