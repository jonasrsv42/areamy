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

/// `up.via(node.at::<Left>())`: left Deferred → Async, keeping its reserved node.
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
            input: Inputs {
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
            input: Inputs {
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
        T::Left: Send + core::marker::Sync,
    {
        let node = self.into_node();
        let reserved = node.input.left;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            input: Inputs {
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
        T::Right: Send + core::marker::Sync,
    {
        let node = self.into_node();
        let reserved = node.input.right;
        let waker = reserved.waker().clone();
        Biunion {
            factory: node.factory,
            options: node.options,
            input: Inputs {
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
