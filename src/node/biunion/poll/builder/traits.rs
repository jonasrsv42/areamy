//! Dispatch traits for biunion builder methods.
//!
//! [`ResolveParent`] dispatches `up.via(node.at::<Side>())` to resolve
//! left or right input to Async based on the side marker.
//!
//! [`ResolveInput`] dispatches `.input::<Side>()` to resolve
//! left or right input to Sync based on the side marker.
//!
//! [`ResolveOutput`] dispatches `.output()` to resolve
//! the output edge.

use super::node::{BuilderInput, Node};
use super::types::Types;
use crate::graph::marker::Multiplicity;
use crate::graph::{Edge, In};
use crate::node::biunion;
use crate::node::biunion::Inputs;
use crate::poll::edge::{Deferred, Kind, Sync};
use crate::poll::input::sync::{Input, Receiver};
use crate::poll::traits::Upstream;
use core::marker::PhantomData;

/// Resolve one input to Async via a parent node.
pub trait ResolveParent<'params, LeftEdge, RightEdge, OutEdge, T>: Multiplicity + Sized
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    Node<'params, LeftEdge, RightEdge, OutEdge, T>: Edge<In<Self>>,
{
    type Resolved;
    fn resolve(
        node: Node<'params, LeftEdge, RightEdge, OutEdge, T>,
        parent: Box<
            dyn Upstream<
                    'params,
                    Message = <Node<'params, LeftEdge, RightEdge, OutEdge, T> as Edge<In<Self>>>::Message,
                    ThreadId = T::ThreadId,
                > + 'params,
        >,
    ) -> Self::Resolved;
}

/// Resolve one input to Sync via `.input::<Side>()`.
pub trait ResolveInput<Edge, Node> {
    type Resolved;
    fn resolve(node: Node) -> Self::Resolved;
}

/// Resolve output edge via `.output()`.
pub trait ResolveOutput<Node> {
    type Resolved;
    fn resolve(node: Node) -> Self::Resolved;
}

// ============================================================
// ResolveInput — Sync, on the side still Deferred
// ============================================================

/// Left Deferred → Sync, woken by its reserved node.
impl<'params, RightEdge, OutEdge, T>
    ResolveInput<Sync, Node<'params, Deferred, RightEdge, OutEdge, T>> for biunion::Left
where
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    T::Left: Send + core::marker::Sync,
{
    type Resolved = Node<'params, Sync, RightEdge, OutEdge, T>;
    fn resolve(node: Node<'params, Deferred, RightEdge, OutEdge, T>) -> Self::Resolved {
        let reserved = node.reservation.left;
        let waker = reserved.waker().clone();
        Node {
            reservation: Inputs {
                left: (),
                right: node.reservation.right,
            },
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: Input {
                    edge: Receiver::new(waker, node.options.bound.left),
                    reserved,
                },
                right: node.input.right,
            },
            output: node.output,
            _phantom: PhantomData,
        }
    }
}

/// Right Deferred → Sync, woken by its reserved node.
impl<'params, LeftEdge, OutEdge, T>
    ResolveInput<Sync, Node<'params, LeftEdge, Deferred, OutEdge, T>> for biunion::Right
where
    LeftEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    T::Right: Send + core::marker::Sync,
{
    type Resolved = Node<'params, LeftEdge, Sync, OutEdge, T>;
    fn resolve(node: Node<'params, LeftEdge, Deferred, OutEdge, T>) -> Self::Resolved {
        let reserved = node.reservation.right;
        let waker = reserved.waker().clone();
        Node {
            reservation: Inputs {
                left: node.reservation.left,
                right: (),
            },
            factory: node.factory,
            options: node.options,
            input: BuilderInput {
                left: node.input.left,
                right: Input {
                    edge: Receiver::new(waker, node.options.bound.right),
                    reserved,
                },
            },
            output: node.output,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// ResolveOutput — Sync
// ============================================================

/// Resolve output to Sync on any node with Deferred output.
impl<'params, LeftEdge, RightEdge, T> ResolveOutput<Node<'params, LeftEdge, RightEdge, Deferred, T>>
    for Sync
where
    LeftEdge: Kind,
    RightEdge: Kind,
    T: Types<'params>,
    T::Out: Clone + Send + core::marker::Sync,
{
    type Resolved = Node<'params, LeftEdge, RightEdge, Sync, T>;
    fn resolve(node: Node<'params, LeftEdge, RightEdge, Deferred, T>) -> Self::Resolved {
        Node {
            reservation: node.reservation,
            factory: node.factory,
            options: node.options,
            input: node.input,
            output: Default::default(),
            _phantom: PhantomData,
        }
    }
}
