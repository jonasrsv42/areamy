use crate::error::Error;
use crate::graph::{Get, Multiplicity, Node, Unary};
use core::marker::PhantomData;

/// What we get from [crate::At::at_ref]. It can't change the node, so we can only [Get] from it.
pub struct SelectRef<'node, NodeType, MultiplicityType> {
    node: &'node NodeType,
    multiplicity: PhantomData<MultiplicityType>,
}

impl<'node, NodeType, MultiplicityType> SelectRef<'node, NodeType, MultiplicityType> {
    pub(super) fn new(node: &'node NodeType, _multiplicity: MultiplicityType) -> Self {
        Self {
            node,
            multiplicity: PhantomData,
        }
    }
}

impl<NodeType: Node, MultiplicityType> Node for SelectRef<'_, NodeType, MultiplicityType> {}

impl<ConnectionType, NodeType, MultiplicityType> Get<ConnectionType, Unary>
    for SelectRef<'_, NodeType, MultiplicityType>
where
    ConnectionType: ?Sized,
    NodeType: Get<ConnectionType, MultiplicityType>,
    MultiplicityType: Multiplicity,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        self.node.get()
    }
}
