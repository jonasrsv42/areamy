use crate::error::Error;
use crate::graph::{self, Add, Unary};
use crate::work::Workable;

/// [`Schedules`] lets one node decide when another one runs, without data flowing between them.
///
/// ```ignore
/// decoder.schedules(logger)?; // `logger` moves into `decoder`, which works it from now on
/// ```
pub trait Schedules<'params> {
    fn schedules<ThreadIdType>(
        &mut self,
        up: impl Workable<ThreadId = ThreadIdType> + 'params,
    ) -> Result<(), Error>
    where
        Self: Add<dyn Workable<ThreadId = ThreadIdType> + 'params, Unary>,
    {
        Add::add(self, Box::new(up))
    }
}

impl<NodeType: graph::Node> Schedules<'_> for NodeType {}

#[cfg(test)]
mod tests {
    use crate::graph::Pushable;
    use crate::node::line::routine::tests::MockLine;
    use crate::work::Line;
    use crate::{DefaultThread, Message, Pushes, Reads, Schedules, Writes};

    /// `pushes` + `schedules` is an owning edge whose signals follow data; the thread hint
    /// pins a thread-generic pair.
    #[test]
    fn schedules_with_a_thread_hint() {
        let mut up = Line::of(MockLine::new());
        let mut writer = up.writer().unwrap();
        let mut down = Line::of(MockLine::new());
        up.pushes(&down).unwrap();
        down.schedules::<DefaultThread>(up).unwrap();
        let mut reader = down.reader().unwrap();

        writer.push(Message::Data(1)).unwrap();

        // 1 → 2 → 4.
        assert_eq!(reader.read().unwrap(), Message::Data(4));
    }
}
