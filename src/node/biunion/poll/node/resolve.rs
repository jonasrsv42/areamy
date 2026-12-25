//! Connecting one input at a time, by `node.at(Left).input()` or `up.via(node.at(Right))`.

use super::Biunion;
use crate::error::Error;
use crate::graph::{Downstream, Edge, In, Select};
use crate::node::biunion::poll::types::Types;
use crate::node::biunion::{self, Inputs};
use crate::poll::edge::{Async, Deferred, InputKind, OutputKind, Sync};
use crate::poll::input;
use crate::poll::traits::Upstream;
use core::marker::PhantomData;

/// This is `up.via(node.at(Left))`. The biunion now owns `up` and gets its left input from it.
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
            inputs: Inputs {
                left: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.inputs.left,
                    bound: node.options.bound.left,
                },
                right: node.inputs.right,
            },
            output_end: node.output_end,
            _phantom: PhantomData,
        })
    }
}

/// This is `up.via(node.at(Right))`. The biunion now owns `up` and gets its right input from it.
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
            inputs: Inputs {
                left: node.inputs.left,
                right: input::r#async::Input {
                    parents: vec![Box::new(upstream)],
                    reserved: node.inputs.right,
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
    /// Open the left input, so that producers on any thread can push into it.
    pub fn input(self) -> Biunion<'params, Sync, RightKind, OutKind, T>
    where
        T::Left: Send,
    {
        let node = self.into_node();
        let reserved = node.inputs.left;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            inputs: Inputs {
                left: input::sync::Input {
                    edge: input::sync::Receiver::new(waker, node.options.bound.left),
                    reserved,
                },
                right: node.inputs.right,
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
    /// Open the right input, so that producers on any thread can push into it.
    pub fn input(self) -> Biunion<'params, LeftKind, Sync, OutKind, T>
    where
        T::Right: Send,
    {
        let node = self.into_node();
        let reserved = node.inputs.right;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            inputs: Inputs {
                left: node.inputs.left,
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
