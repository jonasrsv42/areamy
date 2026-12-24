use crate::edge::policy::FollowData;
use crate::error::Error;
use crate::graph::marker::Unary;
use crate::graph::{Add, BoxAs, Get, Message, Outputs, Pushes};

impl<NodeType> Pushes for NodeType
where
    NodeType: Outputs<Unary>,
    FollowData<Box<NodeType::Sink>>: BoxAs<NodeType::Sink>,
{
    fn pushes<DataType>(&mut self, down: &impl Get<Self::Sink, Unary>) -> Result<(), Error>
    where
        Self::Message: Message<Data = DataType>,
    {
        Add::add(self, FollowData::new(down.get()?).box_as())
    }
}
