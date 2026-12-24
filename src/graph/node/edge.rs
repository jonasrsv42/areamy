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
/// An edge has no value: what a node holds and pushes through is an
/// [Outlet](crate::graph::Outlet).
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
#[diagnostic::on_unimplemented(
    message = "`{Self}` holds no message at `{IdType}`",
    note = "a node with several sides holds one per side: name it, `node.at::<Side>()`",
    note = "a node type of your own names it: `impl Edge<{IdType}> for MyNode {{ type Message = ..; }}`"
)]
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

/// Checked by the compiler, never run. Generic over the node's `Types`, so each end's data is a
/// type of its own: the mocks carry `usize` on every side and wouldn't show a swap.
#[cfg(test)]
#[expect(dead_code)]
mod tests {
    use super::{Edge, In, Out};
    use crate::graph::Select;
    use crate::message::Message;
    use crate::node::{bifurcation, biunion, line};
    use crate::poll::edge::{InputKind, OutputKind};
    use crate::pull::Pullable;
    use crate::work::{Bifurcation, Biunion, Line, Pulled};

    fn holds<NodeType, IdType, MessageType>()
    where
        NodeType: Edge<IdType, Message = MessageType>,
    {
    }

    fn line_ends<T: line::work::node::Types>() {
        holds::<Box<Line<'_, T>>, In, Message<T::In, T::Signal>>();
        holds::<Box<Line<'_, T>>, Out, Message<T::Out, T::Signal>>();
    }

    fn bifurcation_ends<T: bifurcation::work::node::Types>() {
        use bifurcation::{Left, Right};
        holds::<Bifurcation<'_, T>, In, Message<T::In, T::Signal>>();
        holds::<Select<Bifurcation<'_, T>, Left>, Out, Message<T::Left, T::Signal>>();
        holds::<Select<Bifurcation<'_, T>, Right>, Out, Message<T::Right, T::Signal>>();
    }

    fn biunion_ends<T: biunion::work::node::Types>() {
        use biunion::{Left, Right};
        holds::<Select<Biunion<'_, T>, Left>, In, Message<T::Left, T::Signal>>();
        holds::<Select<Biunion<'_, T>, Right>, In, Message<T::Right, T::Signal>>();
        holds::<Biunion<'_, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn poll_line_ends<'params, I: InputKind, O: OutputKind, T>()
    where
        T: line::poll::builder::types::Types<'params>,
    {
        use line::poll::builder::node::Node;
        holds::<Node<'params, I, O, T>, In, Message<T::In, T::Signal>>();
        holds::<Node<'params, I, O, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn poll_biunion_ends<'params, L: InputKind, R: InputKind, O: OutputKind, T>()
    where
        T: biunion::poll::builder::types::Types<'params>,
    {
        use biunion::poll::builder::node::Node;
        use biunion::{Left, Right};
        holds::<Select<Node<'params, L, R, O, T>, Left>, In, Message<T::Left, T::Signal>>();
        holds::<Select<Node<'params, L, R, O, T>, Right>, In, Message<T::Right, T::Signal>>();
        holds::<Node<'params, L, R, O, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn pulled_end<PullableType: Pullable>() {
        holds::<Pulled<'_, PullableType>, Out, PullableType::Message>();
    }
}
