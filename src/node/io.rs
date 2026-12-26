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
    //! Every `Io` over a graph that gives back what we push into it. If the graph forks a signal comes
    //! out twice, with data in between.

    use super::*;
    use crate::graph::{self, Closeable, Outlet, Pushable, TryPush, TryPushable};
    use crate::node::{BifurcationIo, BiunionIo, LineIo};
    use crate::reader::Reader;
    use crate::thread::{DefaultThread, Threaded};
    use crate::work::Workable;
    use crate::{closed, fatal};
    use alloc::collections::VecDeque;
    use alloc::rc::Rc;
    use core::cell::RefCell;

    type Msg = Message<usize, Trackable<&'static str>>;

    /// The data that comes out between the two copies of a signal.
    const LATE: usize = 9;

    #[derive(Default)]
    struct State {
        messages: VecDeque<Msg>,
        closes: usize,
        forks: bool,
        /// The copies that wait on the other side of a bifurcation, if this is one side of it.
        other_side: Option<Vec<Msg>>,
    }

    /// The input of the graph, and its output too.
    #[derive(Clone, Default)]
    struct Graph(Rc<RefCell<State>>);

    impl Graph {
        fn closes(&self) -> usize {
            self.0.borrow().closes
        }
    }

    impl Outlet for Graph {
        type Message = Msg;
    }

    impl Pushable for Graph {
        fn push(&mut self, message: Msg) -> Result<(), Error> {
            let mut state = self.0.borrow_mut();
            if let Message::Data(_) = message {
                state.messages.push_back(message);
                return Ok(());
            }
            if let Some(other_side) = &mut state.other_side {
                other_side.push(message.clone());
            }
            if state.forks {
                state.messages.push_back(message.clone());
                state.messages.push_back(Message::Data(LATE));
            }
            state.messages.push_back(message);
            Ok(())
        }
    }

    impl TryPushable for Graph {
        fn try_push(&mut self, message: Msg) -> Result<TryPush<Msg>, Error> {
            self.push(message).map(|()| TryPush::Pushed)
        }
    }

    impl Closeable for Graph {
        fn close(&mut self) -> Result<(), Error> {
            self.0.borrow_mut().closes += 1;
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
            Ok(self.0.borrow_mut().messages.pop_front())
        }
    }

    /// The node of a [BifurcationIo]. The `mark`s find everything there already, so it is only
    /// worked once they run out.
    struct Broken;

    impl graph::Node for Broken {}

    impl Threaded for Broken {
        type ThreadId = DefaultThread;
    }

    impl Workable for Broken {
        fn work(&mut self) -> Result<(), Error> {
            Err(fatal!("node broke"))
        }
    }

    /// Pushes data around somebody else's signals, then our own signal by `chase`. We get all of the
    /// data up to the last copy of ours, and nothing stays behind.
    #[track_caller]
    fn chases_the_last_copy(bifurcation: bool, chase: impl Fn(Graph) -> Vec<usize>) {
        for forks in [false, true] {
            let mut graph = Graph::default();
            for message in [
                Message::Data(1),
                Message::Marker("other".into()),
                Message::Flush("other".into()),
                Message::Data(2),
            ] {
                graph.push(message).unwrap();
            }
            graph.0.borrow_mut().forks = forks;
            graph.0.borrow_mut().other_side = bifurcation.then(Vec::new);
            let expected = if forks { vec![1, 2, LATE] } else { vec![1, 2] };
            assert_eq!(chase(graph.clone()), expected, "forks: {forks}");
            assert_eq!(graph.poll().unwrap(), None);
        }
    }

    /// Whether what `chase` pushed was a Flush.
    fn pushes_a_flush(chase: impl FnOnce(Graph, Graph)) -> bool {
        let (sink, empty) = (Graph::default(), Graph::default());
        chase(sink.clone(), empty);
        let pushed = sink.0.borrow_mut().messages.pop_front();
        matches!(pushed.unwrap(), Message::Flush(_))
    }

    #[test]
    fn a_flush_or_mark_returns_the_data_up_to_the_last_copy() {
        let idle = Graph::default;
        chases_the_last_copy(false, |fork| {
            LineIo::new(fork.clone(), fork).flush("ours").unwrap()
        });
        chases_the_last_copy(false, |fork| {
            LineIo::new(fork.clone(), fork).mark("ours").unwrap()
        });
        chases_the_last_copy(false, |fork| {
            let mut io = BiunionIo::new(fork.clone(), idle(), fork);
            io.left_mark("ours").unwrap()
        });
        chases_the_last_copy(false, |fork| {
            let mut io = BiunionIo::new(idle(), fork.clone(), fork);
            io.right_mark("ours").unwrap()
        });
        chases_the_last_copy(true, |fork| {
            let mut io = BifurcationIo::new(fork.clone(), fork, idle(), Broken);
            io.left_mark("ours").unwrap()
        });
        chases_the_last_copy(true, |fork| {
            let mut io = BifurcationIo::new(fork.clone(), idle(), fork, Broken);
            io.right_mark("ours").unwrap()
        });
    }

    /// Only `flush` makes a routine give what it holds.
    #[test]
    fn only_a_flush_flushes() {
        assert!(pushes_a_flush(|sink, empty| {
            let _ = LineIo::new(sink, empty).flush("f");
        }));
        assert!(!pushes_a_flush(|sink, empty| {
            let _ = LineIo::new(sink, empty).mark("m");
        }));
        assert!(!pushes_a_flush(|sink, empty| {
            let _ = BiunionIo::new(sink, Graph::default(), empty).left_mark("m");
        }));
        assert!(!pushes_a_flush(|sink, empty| {
            let _ = BiunionIo::new(Graph::default(), sink, empty).right_mark("m");
        }));
        assert!(!pushes_a_flush(|sink, empty| {
            let _ = BifurcationIo::new(sink, empty, Graph::default(), Broken).left_mark("m");
        }));
        assert!(!pushes_a_flush(|sink, empty| {
            let _ = BifurcationIo::new(sink, Graph::default(), empty, Broken).right_mark("m");
        }));
    }

    /// Closing an `Io` closes each of its inputs, and so does dropping it.
    #[test]
    fn a_closed_or_dropped_io_closes_its_inputs() {
        let (left, right, out) = (Graph::default(), Graph::default(), Graph::default());

        let mut io = LineIo::new(left.clone(), out.clone());
        io.close().unwrap();
        assert_eq!(left.closes(), 1);
        drop(io);
        assert_eq!(left.closes(), 2);

        let mut io = BiunionIo::new(left.clone(), right.clone(), out.clone());
        io.close().unwrap();
        assert_eq!((left.closes(), right.closes()), (3, 1));
        drop(io);
        assert_eq!((left.closes(), right.closes()), (4, 2));

        let mut io = BifurcationIo::new(left.clone(), out.clone(), out.clone(), Broken);
        io.close().unwrap();
        assert_eq!(left.closes(), 5);
        drop(io);
        assert_eq!(left.closes(), 6);
        assert_eq!(out.closes(), 0);
    }

    #[test]
    fn a_side_that_runs_out_ends_with_the_nodes_error() {
        let mut io =
            BifurcationIo::new(Graph::default(), Graph::default(), Graph::default(), Broken);
        for error in [io.left_read().unwrap_err(), io.right_read().unwrap_err()] {
            assert!(error.to_string().contains("node broke"), "{error}");
        }
    }
}
