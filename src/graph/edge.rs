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

/// Identifies an end that data enters a node by.
pub struct In<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);

/// Identifies an end that data leaves a node by.
pub struct Out<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);
