use crate::graph::marker::{Connection, Multiplicity};
use crate::graph::{Edge, In, Out};
use core::marker::PhantomData;

/// [`Select`] is a node moved at one side. See [crate::At::at].
#[must_use = "a moved side only feeds `via` / `reader` / `input`; borrow with `at_mut` / `at_ref` for the rest"]
pub struct Select<NodeType, MultiplicityType> {
    node: NodeType,
    multiplicity: PhantomData<MultiplicityType>,
}

impl<NodeType: Connection, MultiplicityType> Connection for Select<NodeType, MultiplicityType> {}

/// A moved side is the node's end at that side, seen as single-ended.
impl<NodeType, MultiplicityType> Edge<In> for Select<NodeType, MultiplicityType>
where
    NodeType: Edge<In<MultiplicityType>>,
    MultiplicityType: Multiplicity,
{
    type Message = NodeType::Message;
}

impl<NodeType, MultiplicityType> Edge<Out> for Select<NodeType, MultiplicityType>
where
    NodeType: Edge<Out<MultiplicityType>>,
    MultiplicityType: Multiplicity,
{
    type Message = NodeType::Message;
}

impl<NodeType, MultiplicityType> Select<NodeType, MultiplicityType> {
    pub(super) fn new(node: NodeType) -> Self {
        Self {
            node,
            multiplicity: PhantomData,
        }
    }

    pub(crate) fn into_node(self) -> NodeType {
        self.node
    }
}
