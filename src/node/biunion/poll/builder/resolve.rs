//! Resolving one side of a biunion's input, named with [`At::at`](crate::At::at).

use super::node::{BuilderInput, Node};
use super::types::Types;
use crate::error::Error;
use crate::graph::{Downstream, Edge, In, Select};
use crate::node::biunion;
use crate::poll::edge::{Async, Deferred, InputKind, OutputKind, Sync};
use crate::poll::input;
use crate::poll::traits::Upstream;
use core::marker::PhantomData;

/// `up.via(node.at::<Left>())`: left Deferred → Async, keeping its reserved node.
impl<'params, RightEdge, OutEdge, T, UpstreamType> Downstream<UpstreamType>
    for Select<Node<'params, Deferred, RightEdge, OutEdge, T>, biunion::Left>
where
    RightEdge: InputKind,
    OutEdge: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Node<'params, Async, RightEdge, OutEdge, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Node {
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.input.left,
                    bound: node.options.bound.left,
                },
                right: node.input.right,
            },
            output: node.output,
            _phantom: PhantomData,
        })
    }
}

/// `up.via(node.at::<Right>())`: right Deferred → Async, keeping its reserved node.
impl<'params, LeftEdge, OutEdge, T, UpstreamType> Downstream<UpstreamType>
    for Select<Node<'params, LeftEdge, Deferred, OutEdge, T>, biunion::Right>
where
    LeftEdge: InputKind,
    OutEdge: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Node<'params, LeftEdge, Async, OutEdge, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Node {
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: node.input.left,
                right: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.input.right,
                    bound: node.options.bound.right,
                },
            },
            output: node.output,
            _phantom: PhantomData,
        })
    }
}

impl<'params, RightEdge, OutEdge, T>
    Select<Node<'params, Deferred, RightEdge, OutEdge, T>, biunion::Left>
where
    RightEdge: InputKind,
    OutEdge: OutputKind,
    T: Types<'params>,
{
    /// Resolve the left input to [`Sync`]: a sync→poll bridge woken by its reserved node.
    pub fn input(self) -> Node<'params, Sync, RightEdge, OutEdge, T>
    where
        T::Left: Send + core::marker::Sync,
    {
        let node = self.into_node();
        let reserved = node.input.left;
        let waker = reserved.waker().clone();
        Node {
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: input::sync::Input {
                    edge: input::sync::Receiver::new(waker, node.options.bound.left),
                    reserved,
                },
                right: node.input.right,
            },
            output: node.output,
            _phantom: PhantomData,
        }
    }
}

impl<'params, LeftEdge, OutEdge, T>
    Select<Node<'params, LeftEdge, Deferred, OutEdge, T>, biunion::Right>
where
    LeftEdge: InputKind,
    OutEdge: OutputKind,
    T: Types<'params>,
{
    /// Resolve the right input to [`Sync`]: a sync→poll bridge woken by its reserved node.
    pub fn input(self) -> Node<'params, LeftEdge, Sync, OutEdge, T>
    where
        T::Right: Send + core::marker::Sync,
    {
        let node = self.into_node();
        let reserved = node.input.right;
        let waker = reserved.waker().clone();
        Node {
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: node.input.left,
                right: input::sync::Input {
                    edge: input::sync::Receiver::new(waker, node.options.bound.right),
                    reserved,
                },
            },
            output: node.output,
            _phantom: PhantomData,
        }
    }
}
