// `up.via(node.at::<Side>())` on every state with that side Deferred

use super::node::{BuilderInput, Node};
use super::types::Types;
use crate::error::Error;
use crate::graph::{Downstream, Edge, In, Select};
use crate::node::biunion;
use crate::poll::edge::{Async, Deferred, Kind};
use crate::poll::input;
use crate::poll::traits::Upstream;
use core::marker::PhantomData;

/// `up.via(node.at::<Left>())`: left Deferred → Async, keeping its reserved node.
impl<'params, RightEdge, OutEdge, T, UpstreamType> Downstream<UpstreamType, T::Left>
    for Select<Node<'params, Deferred, RightEdge, OutEdge, T>, biunion::Left>
where
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Node<'params, Async, RightEdge, OutEdge, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Node {
            reservation: node.reservation,
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                },
                right: node.input.right,
            },
            output: node.output,
            _phantom: PhantomData,
        })
    }
}

/// `up.via(node.at::<Right>())`: right Deferred → Async, keeping its reserved node.
impl<'params, LeftEdge, OutEdge, T, UpstreamType> Downstream<UpstreamType, T::Right>
    for Select<Node<'params, LeftEdge, Deferred, OutEdge, T>, biunion::Right>
where
    LeftEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Node<'params, LeftEdge, Async, OutEdge, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Node {
            reservation: node.reservation,
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: node.input.left,
                right: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                },
            },
            output: node.output,
            _phantom: PhantomData,
        })
    }
}
