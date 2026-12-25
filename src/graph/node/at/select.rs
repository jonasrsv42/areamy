use crate::graph::{Edge, In, Multiplicity, Node, Out};
use core::marker::PhantomData;

/// [`Select`] is a node moved at one [Multiplicity]. See [crate::At::at].
#[must_use = "a moved node does nothing until a call consumes it; `at_mut` / `at_ref` borrow it instead"]
pub struct Select<NodeType, MultiplicityType> {
    node: NodeType,
    multiplicity: PhantomData<MultiplicityType>,
}

impl<NodeType: Node, MultiplicityType> Node for Select<NodeType, MultiplicityType> {}

/// The node's end at that [Multiplicity], seen as single-ended.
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
    pub(super) fn new(node: NodeType, _multiplicity: MultiplicityType) -> Self {
        Self {
            node,
            multiplicity: PhantomData,
        }
    }

    pub(crate) fn into_node(self) -> NodeType {
        self.node
    }
}
