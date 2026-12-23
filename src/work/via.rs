use crate::error::Error;
use crate::graph::marker::Multiplicity;
use crate::graph::{Add, Downstream, Edge, Get, In, Select};
use crate::node::bifurcation::work::node::{Bifurcation, Types as BifurcationTypes};
use crate::node::biunion::work::node::{Biunion, Types as BiunionTypes};
use crate::node::biunion::{Left, Right};
use crate::node::line::work::node::{Line, Types as LineTypes};
use crate::work::{Sink, Workable};

mod upstream;

pub use upstream::Upstream;

// Owning work edges ([crate::Via]): one impl per downstream input; the upstream is a whole node
// or one moved at a side, either way an [Upstream]. A concrete `Self` per impl keeps rustc to one
// candidate, so a data mismatch reads `expected .., found ..`.

type UpstreamSink<'params, MessageType> = dyn Sink<Message = MessageType> + Send + Sync + 'params;

/// The downstream owns the upstream: it schedules it, and the upstream pushes into its input
/// directly.
///
/// Signals pass as-is: the upstream is moved into the downstream, so owning chains can't cycle
/// and forwarding can't loop.
fn adopt<'params, UpstreamType, DownstreamType, MultiplicityType>(
    upstream: UpstreamType,
    downstream: &mut DownstreamType,
) -> Result<(), Error>
where
    UpstreamType: Upstream<'params>,
    DownstreamType: Add<dyn Workable<ThreadId = UpstreamType::ThreadId> + 'params, MultiplicityType>
        + Get<UpstreamSink<'params, UpstreamType::Message>, MultiplicityType>,
    MultiplicityType: Multiplicity,
{
    let upstream = upstream.feed(downstream.get()?)?;
    Add::add(downstream, upstream)
}

impl<'params, T, UpstreamType> Downstream<UpstreamType> for Line<'params, T>
where
    T: LineTypes<In: 'static, Signal: 'static>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Self;
    fn own(mut self, upstream: UpstreamType) -> Result<Self, Error> {
        adopt(upstream, &mut self)?;
        Ok(self)
    }
}

impl<'params, T, UpstreamType> Downstream<UpstreamType> for Bifurcation<'params, T>
where
    T: BifurcationTypes,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Self;
    fn own(mut self, upstream: UpstreamType) -> Result<Self, Error> {
        adopt(upstream, &mut self)?;
        Ok(self)
    }
}

impl<'params, T, UpstreamType> Downstream<UpstreamType> for Select<Biunion<'params, T>, Left>
where
    T: BiunionTypes,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Biunion<'params, T>;
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let mut node = self.into_node();
        // The side is named: inferred, a wrong `Edge<In<Left>>` would pick the other side.
        adopt::<_, _, Left>(upstream, &mut node)?;
        Ok(node)
    }
}

impl<'params, T, UpstreamType> Downstream<UpstreamType> for Select<Biunion<'params, T>, Right>
where
    T: BiunionTypes,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Biunion<'params, T>;
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let mut node = self.into_node();
        adopt::<_, _, Right>(upstream, &mut node)?;
        Ok(node)
    }
}

#[cfg(test)]
mod tests {
    use crate::biunion::{Left, Right};
    use crate::graph::Pushable;
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::node::biunion::routine::tests::MockBiunion;
    use crate::node::line::routine::tests::MockLine;
    use crate::work::{Bifurcation, Biunion, Line};
    use crate::{At, Message, Reads, Tees, Via, Writes, bifurcation};

    #[test]
    fn via_into_each_biunion_side() {
        let left = Line::of(MockLine::new());
        let right = Line::of(MockLine::new());
        let mut left_writer = left.writer().unwrap();
        let mut right_writer = right.writer().unwrap();

        let biunion = Biunion::of(MockBiunion::new());
        let biunion = left.via(biunion.at::<Left>()).unwrap();
        let biunion = right.via(biunion.at::<Right>()).unwrap();
        let mut reader = biunion.reader().unwrap();

        left_writer.push(Message::Data(1)).unwrap();
        right_writer.push(Message::Data(1)).unwrap();

        let mut outputs = vec![reader.read().unwrap(), reader.read().unwrap()];
        outputs.sort_by_key(|m| match m {
            Message::Data(d) => *d,
            _ => usize::MAX,
        });
        // Left: 2 * 2 + 0, right: 2 * 3 + 1 (MockLine doubles first).
        assert_eq!(outputs, vec![Message::Data(4), Message::Data(7)]);
    }

    /// Both bifurcation sides carry `usize`: the moved side names the owning edge, the borrowed
    /// side a tee.
    #[test]
    fn via_from_a_moved_side() {
        let head = Line::of(MockLine::new());
        let mut writer = head.writer().unwrap();
        let mut router = head.via(Bifurcation::of(MockBifurcation::new())).unwrap();
        let mut right = router.at_mut::<bifurcation::Right>().tee().unwrap();
        let tail = router
            .at::<bifurcation::Left>()
            .via(Line::of(MockLine::new()))
            .unwrap();
        let mut reader = tail.reader().unwrap();

        writer.push(Message::Data(1)).unwrap();

        // Head 1 → 2; left 2 * 2 → tail 8; right 2 * 3 = 6.
        assert_eq!(reader.read().unwrap(), Message::Data(8));
        assert_eq!(right.read().unwrap(), Message::Data(6));
    }

    /// A moved side owned by a moved side: bifurcation Right into biunion Right.
    #[test]
    fn via_from_a_side_into_a_side() {
        let head = Line::of(MockLine::new());
        let left = Line::of(MockLine::new());
        let mut head_writer = head.writer().unwrap();
        let mut left_writer = left.writer().unwrap();

        let mut router = head.via(Bifurcation::of(MockBifurcation::new())).unwrap();
        let mut dropped = router.at_mut::<bifurcation::Left>().tee::<usize>().unwrap();
        let merge = Biunion::of(MockBiunion::new());
        let merge = left.via(merge.at::<Left>()).unwrap();
        let merge = router
            .at::<bifurcation::Right>()
            .via(merge.at::<Right>())
            .unwrap();
        let mut reader = merge.reader().unwrap();

        head_writer.push(Message::Data(1)).unwrap();
        left_writer.push(Message::Data(1)).unwrap();

        let mut outputs = vec![reader.read().unwrap(), reader.read().unwrap()];
        outputs.sort_by_key(|m| match m {
            Message::Data(d) => *d,
            _ => usize::MAX,
        });
        // Left 1 → 2 → 2 * 2; right 1 → 2 → 2 * 3 = 6 → 6 * 3; the biunion adds 0 then 1.
        assert!(
            outputs == vec![Message::Data(4), Message::Data(19)]
                || outputs == vec![Message::Data(5), Message::Data(18)],
            "{outputs:?}"
        );
        assert_eq!(dropped.read().unwrap(), Message::Data(4));
    }

    /// Boxed nodes work at both ends; a boxed downstream stays boxed.
    #[test]
    fn via_through_boxes() {
        let head = Box::new(Line::of(MockLine::new()));
        let mut writer = head.writer().unwrap();
        let tail: Box<Line<'_, _>> = head.via(Box::new(Line::of(MockLine::new()))).unwrap();
        let mut reader = tail.reader().unwrap();

        writer.push(Message::Data(1)).unwrap();

        // 1 → 2 → 4.
        assert_eq!(reader.read().unwrap(), Message::Data(4));
    }
}
