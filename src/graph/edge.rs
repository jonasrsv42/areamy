use crate::graph::Message;
use crate::graph::marker::{Multiplicity, Unary};
use core::marker::PhantomData;

/// A node's data end at an identifier: the [Message] that enters or leaves the node there.
///
/// The identifier is a direction with a side inside it: [In] or [Out], at [Unary] where the node
/// has one end in that direction, at a named [Multiplicity] where it has several.
///
/// The node implements [Edge], once per identifier, so a node is its set of edges: a map, in
/// types, from its identifiers to the messages they hold. Identifiers are the node's alone. A
/// [Message] doesn't know which end it passes, and neither does the [channel](crate::edge) that
/// carries it.
///
/// An edge is data only. Scheduling is the node's [Threaded](crate::thread::Threaded) color,
/// which no edge carries.
///
/// ```
/// # type Signal = areamy::Trackable<&'static str>;
/// use areamy::Message;
/// use areamy::bifurcation::{Left, Right};
/// use areamy::graph::{Edge, In, Out};
///
/// struct Router;
///
/// impl Edge<In> for Router {
///     type Message = Message<Vec<u8>, Signal>;
/// }
/// impl Edge<Out<Left>> for Router {
///     type Message = Message<String, Signal>;
/// }
/// impl Edge<Out<Right>> for Router {
///     type Message = Message<f32, Signal>;
/// }
///
/// let _left: <Router as Edge<Out<Left>>>::Message = Message::Data(String::from("speech"));
/// ```
pub trait Edge<IdType> {
    /// What this end holds.
    type Message: Message;
}

impl<IdType, NodeType: Edge<IdType> + ?Sized> Edge<IdType> for Box<NodeType> {
    type Message = NodeType::Message;
}

/// Identifies an end that data enters a node by.
pub struct In<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);

/// Identifies an end that data leaves a node by.
pub struct Out<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);

/// Checked by the compiler: a wrong message at any end doesn't build.
///
/// Two-sided nodes are checked for any `Types`, where each side's data is a type of its own; the
/// mocks carry one type on every side and wouldn't show a swap.
#[cfg(test)]
mod tests {
    use super::{Edge, In, Out};
    use crate::graph::Select;
    use crate::message::Message;
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::node::bifurcation::work::node as bifurcation_node;
    use crate::node::biunion::routine::tests::MockBiunion;
    use crate::node::biunion::work::node as biunion_node;
    use crate::node::line::routine::tests::AccMockLine;
    use crate::node::line::work::node as line_node;
    use crate::work::{Bifurcation, Biunion, Line};
    use crate::{DefaultThread, Trackable, bifurcation, biunion};

    type Signal = Trackable<&'static str>;
    type TestLine =
        Line<'static, line_node::Node<usize, Vec<usize>, Signal, DefaultThread, AccMockLine>>;

    fn holds<NodeType, IdType, MessageType>()
    where
        NodeType: Edge<IdType, Message = MessageType>,
    {
    }

    #[test]
    fn line_holds_a_message_at_each_end() {
        holds::<TestLine, In, Message<usize, Signal>>();
        holds::<TestLine, Out, Message<Vec<usize>, Signal>>();
    }

    #[test]
    fn bifurcation_holds_a_message_at_each_end() {
        fn ends<T: bifurcation_node::Types>() {
            use bifurcation::{Left, Right};
            holds::<Bifurcation<'_, T>, In, Message<T::In, T::Signal>>();
            holds::<Bifurcation<'_, T>, Out<Left>, Message<T::Left, T::Signal>>();
            holds::<Bifurcation<'_, T>, Out<Right>, Message<T::Right, T::Signal>>();

            holds::<Select<Bifurcation<'_, T>, Left>, Out, Message<T::Left, T::Signal>>();
            holds::<Select<Bifurcation<'_, T>, Right>, Out, Message<T::Right, T::Signal>>();
        }
        ends::<bifurcation_node::Node<usize, usize, usize, Signal, DefaultThread, MockBifurcation>>(
        );
    }

    #[test]
    fn biunion_holds_a_message_at_each_end() {
        fn ends<T: biunion_node::Types>() {
            use biunion::{Left, Right};
            holds::<Biunion<'_, T>, In<Left>, Message<T::Left, T::Signal>>();
            holds::<Biunion<'_, T>, In<Right>, Message<T::Right, T::Signal>>();
            holds::<Biunion<'_, T>, Out, Message<T::Out, T::Signal>>();

            holds::<Select<Biunion<'_, T>, Left>, In, Message<T::Left, T::Signal>>();
            holds::<Select<Biunion<'_, T>, Right>, In, Message<T::Right, T::Signal>>();
        }
        ends::<biunion_node::Node<usize, usize, usize, Signal, DefaultThread, MockBiunion>>();
    }

    #[test]
    fn boxed_node_holds_what_the_node_holds() {
        holds::<Box<TestLine>, In, Message<usize, Signal>>();
        holds::<Box<TestLine>, Out, Message<Vec<usize>, Signal>>();
        holds::<Box<dyn Edge<In, Message = Message<f32, Signal>>>, In, Message<f32, Signal>>();
    }
}
