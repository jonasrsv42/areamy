//! \[EXPERIMENTAL\] Track signals in graph using [Trackable].
use crate::signal::Origin;
use alloc::sync::Arc;
use core::fmt::Debug;
use core::ops::Deref;

/// [`Trackable`] is a signal type that encapsulates the usual
/// user provided [`Origin`] signal.
///
/// [Trackable] adds reference counting to a [Origin] it is used
/// as a means of aiding synchronization via signal tracking.
///
/// The graph synchronization feature
/// via signals is still very **Experimental** and under development.
///
/// Illustrating with an example, Imagine the following graph with a circular
/// push path.
///
/// ```bash
///   _____________
///   v            |
///  Node (1) -> Node (2) -> Out
/// ```
/// When a signal is passed it will fork at Node (2)
/// one will enter the Out leaf and one traverse back to Node (1).
///
/// If data also traversed across the [crate::graph::Pushable] connection as part of for example
/// a [crate::message::Message::Flush] we do not want to accept the first instance of the signal entering
/// `Out` as a `Complete` flush. Because the `Flush` may have triggered some new output going into
/// Node (1) and when Node (1) is [crate::message::Message::Flush] by the signal chasing it (Or even by it
/// just receiving the new data) it may produce new output for Node (2) and the cycle may repeat.
///
/// The idea is that when we are [crate::message::Message::Flush]ing we don't just want to wait to receive the
/// signal at our output node. But we want to wait until the signal has chased around the graph and
/// the graph is no longer transmitting data as part of the signal traversal.
///
/// For this to work as intended there should only be a [crate::message::Message::Flush] signal of
/// the same origin at the same time. If there's multiple signals or if data is actively being
/// pushed into the graph during the [crate::message::Message::Flush] then behaviour is not entirely defined
/// yet.
///
/// The count can't tell a copy that is still on its way from one that is sitting somewhere nobody
/// reads, e.g. in a tee or behind a `pushes` that doesn't lead back to our output. If there is such
/// a copy, or if the signal is dropped before it gets to our output, then whoever waits for it
/// waits forever.
//
// TODO: wake whoever waits when the last copy is dropped, instead of reading the count when a copy
// arrives. A copy can be dropped after we looked, and then nobody looks again.
#[derive(Debug)]
pub struct Trackable<OriginType>
where
    OriginType: Origin,
{
    /// Only cloned together with the [Trackable], since we use its strong count for
    /// [Trackable::active].
    origin: Arc<OriginType>,
}

/// We write it by hand since a derive would ask for the origin to be [Clone] too.
impl<OriginType> Clone for Trackable<OriginType>
where
    OriginType: Origin,
{
    fn clone(&self) -> Self {
        Trackable {
            origin: self.origin.clone(),
        }
    }
}

impl<OriginType> Trackable<OriginType>
where
    OriginType: Origin,
{
    pub fn new(origin: OriginType) -> Self {
        Trackable {
            origin: Arc::new(origin),
        }
    }

    /// How many copies of this signal are alive, this one included.
    pub fn active(&self) -> usize {
        Arc::strong_count(&self.origin)
    }
}

impl From<&'static str> for Trackable<&'static str> {
    fn from(val: &'static str) -> Self {
        Trackable::new(val)
    }
}

impl<OriginType> PartialEq for Trackable<OriginType>
where
    OriginType: Origin,
{
    fn eq(&self, other: &Self) -> bool {
        self.origin == other.origin
    }
}

impl<OriginType> Eq for Trackable<OriginType> where OriginType: Origin {}
impl<OriginType> Origin for Trackable<OriginType> where OriginType: Origin {}

impl<OriginType> Deref for Trackable<OriginType>
where
    OriginType: Origin,
{
    type Target = OriginType;

    fn deref(&self) -> &Self::Target {
        &self.origin
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::work;
    use crate::{At, DefaultThread, Message, Pushable, Tees, Workable, Writes, bifurcation};

    /// We need many more tests here to ensure Tracking behaves reasonably in semi-complex graphs! :)

    #[test]
    fn trackable_signal_tracks_active() {
        let mut bifur = work::Bifurcation::of(MockBifurcation::new());

        let mut writer = bifur.writer().unwrap();

        let mut left_reader = bifur.at_mut(bifurcation::Left).tee().unwrap();
        let mut right_reader = bifur.at_mut(bifurcation::Right).tee().unwrap();

        let mut workable: Box<dyn Workable<ThreadId = DefaultThread>> = Box::new(bifur);

        let hello_track = Trackable::new("hello");

        // It is the only one so it's final.
        assert_eq!(hello_track.active(), 1);

        // Add one flush
        writer.push(Message::Flush(hello_track.clone())).unwrap();

        assert_eq!(hello_track.active(), 2);
        workable.work().unwrap();

        {
            let _signal = left_reader.read().unwrap();

            // There is 3 instances alive now. One inside the signal variable above and one inside
            // the output of the right_sink and the original one.
            assert_eq!(hello_track.active(), 3);
        }

        // Now 2 cause we dropped the last _signal
        assert_eq!(hello_track.active(), 2);

        {
            let _signal = right_reader.read().unwrap();

            // There is 2 instances alive now. This one and the original one.
            assert_eq!(hello_track.active(), 2);
        }

        // Now only original instance is alive.
        assert_eq!(hello_track.active(), 1);
    }
}
