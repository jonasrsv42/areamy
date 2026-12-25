//! Resolving one side of a biunion's input, named with [`At::at`](crate::At::at).

use super::Biunion;
use crate::error::Error;
use crate::graph::{Downstream, Edge, In, Select};
use crate::node::biunion::poll::types::Types;
use crate::node::biunion::{self, Inputs};
use crate::poll::edge::{Async, Deferred, InputKind, OutputKind, Sync};
use crate::poll::input;
use crate::poll::traits::Upstream;
use core::marker::PhantomData;

/// `up.via(node.at(Left))`: left Deferred → Async, keeping its reserved node.
impl<'params, RightKind, OutKind, T, UpstreamType> Downstream<UpstreamType>
    for Select<Biunion<'params, Deferred, RightKind, OutKind, T>, biunion::Left>
where
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Biunion<'params, Async, RightKind, OutKind, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Biunion {
            factory: node.factory,
            options: node.options,
            input_ends: Inputs {
                left: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.input_ends.left,
                    bound: node.options.bound.left,
                },
                right: node.input_ends.right,
            },
            output_end: node.output_end,
            _phantom: PhantomData,
        })
    }
}

/// `up.via(node.at(Right))`: right Deferred → Async, keeping its reserved node.
impl<'params, LeftKind, OutKind, T, UpstreamType> Downstream<UpstreamType>
    for Select<Biunion<'params, LeftKind, Deferred, OutKind, T>, biunion::Right>
where
    LeftKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Biunion<'params, LeftKind, Async, OutKind, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        let node = self.into_node();
        Ok(Biunion {
            factory: node.factory,
            options: node.options,
            input_ends: Inputs {
                left: node.input_ends.left,
                right: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.input_ends.right,
                    bound: node.options.bound.right,
                },
            },
            output_end: node.output_end,
            _phantom: PhantomData,
        })
    }
}

impl<'params, RightKind, OutKind, T>
    Select<Biunion<'params, Deferred, RightKind, OutKind, T>, biunion::Left>
where
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    /// Resolve the left input to [`Sync`]: a sync→poll bridge woken by its reserved node.
    pub fn input(self) -> Biunion<'params, Sync, RightKind, OutKind, T>
    where
        T::Left: Send,
    {
        let node = self.into_node();
        let reserved = node.input_ends.left;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            input_ends: Inputs {
                left: input::sync::Input {
                    edge: input::sync::Receiver::new(waker, node.options.bound.left),
                    reserved,
                },
                right: node.input_ends.right,
            },
            output_end: node.output_end,
            _phantom: PhantomData,
        }
    }
}

impl<'params, LeftKind, OutKind, T>
    Select<Biunion<'params, LeftKind, Deferred, OutKind, T>, biunion::Right>
where
    LeftKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    /// Resolve the right input to [`Sync`]: a sync→poll bridge woken by its reserved node.
    pub fn input(self) -> Biunion<'params, LeftKind, Sync, OutKind, T>
    where
        T::Right: Send,
    {
        let node = self.into_node();
        let reserved = node.input_ends.right;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            input_ends: Inputs {
                left: node.input_ends.left,
                right: input::sync::Input {
                    edge: input::sync::Receiver::new(waker, node.options.bound.right),
                    reserved,
                },
            },
            output_end: node.output_end,
            _phantom: PhantomData,
        }
    }
}
