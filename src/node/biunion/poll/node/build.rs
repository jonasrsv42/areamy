//! Builds a biunion whose inputs are both wired.

use super::Biunion;
use crate::edge::rotate::Rotate;
use crate::edge::single::Single;
use crate::error::Error;
use crate::graph::Receivable;
use crate::message::Message;
use crate::node::biunion::Inputs;
use crate::node::biunion::poll::factory::{BiunionRoutineFactory, BiunionWakers};
use crate::node::biunion::poll::phases;
use crate::node::biunion::poll::types::Types;
use crate::poll::edge::{self, Deferred, OutputKind};
use crate::poll::graph::{Graph, GraphBuilder};
use crate::poll::input::{Ready, Wired};
use crate::poll::traits::Upstream;
use crate::poll::{Budget, Phase};

/// Add a biunion's four phases to `graph`, reading `inputs` and draining into `output`. Its work
/// and output slots are made here, after any parents of `inputs` were built.
fn assemble<'params, T, LeftTargetType, RightTargetType, OutputType>(
    factory: T::Factory,
    inputs: Inputs<Ready<LeftTargetType, T::ThreadId>, Ready<RightTargetType, T::ThreadId>>,
    output: OutputType,
    budget: Budget,
    graph: &mut Graph<'params, T::ThreadId>,
) where
    T: Types<'params>,
    LeftTargetType: Receivable<Message = Message<T::Left, T::Signal>> + 'params,
    RightTargetType: Receivable<Message = Message<T::Right, T::Signal>> + 'params,
    OutputType: Rotate<Message = Message<T::Out, T::Signal>> + 'params,
{
    let work = graph.slot();
    let output_slot = graph.slot();
    let left_waker = inputs.left.slot.cx().wake.local.clone();
    let right_waker = inputs.right.slot.cx().wake.local.clone();
    let routine = factory.create(BiunionWakers {
        input: Inputs {
            left: left_waker.clone(),
            right: right_waker.clone(),
        },
        work: work.cx().clone(),
        output: output_slot.cx().wake.local.clone(),
    });
    let phases = phases::PhaseConstraint::phases(
        Inputs {
            left: Phase {
                target: inputs.left.target,
                waker: left_waker,
            },
            right: Phase {
                target: inputs.right.target,
                waker: right_waker,
            },
        },
        Phase {
            target: routine,
            waker: work.cx().wake.local.clone(),
        },
        output,
        output_slot.cx().wake.clone(),
        budget,
    );
    graph.add(inputs.left.slot, phases.inputs.left);
    graph.add(inputs.right.slot, phases.inputs.right);
    graph.add(work, phases.work);
    graph.add(output_slot, phases.output);
}

/// Any wired inputs, such as [Sync](edge::Sync) or [Async](edge::Async), and any output.
/// `Self: Send` repeats [GraphBuilder]'s own bound: every state is, but not visibly for any kind.
impl<'params, LeftKind, RightKind, OutKind, T> GraphBuilder<'params, T::ThreadId>
    for Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: Wired,
    RightKind: Wired,
    OutKind: OutputKind,
    T: Types<'params>,
    OutKind::Built<'params, Message<T::Out, T::Signal>>:
        Rotate<Message = Message<T::Out, T::Signal>>,
    Self: Send,
{
    fn build(self: Box<Self>, graph: &mut Graph<'params, T::ThreadId>) -> Result<(), Error> {
        let left = LeftKind::ready(self.input.left, graph)?;
        let right = RightKind::ready(self.input.right, graph)?;
        let inputs = Inputs { left, right };
        let output: OutKind::Built<'params, _> = self.output.into();
        assemble::<T, _, _, _>(self.factory, inputs, output, self.options.budget, graph);
        Ok(())
    }
}

/// Any wired inputs; the output is the edge its owner made.
impl<'params, LeftKind, RightKind, T> Upstream<'params>
    for Biunion<'params, LeftKind, RightKind, Deferred, T>
where
    LeftKind: Wired,
    RightKind: Wired,
    T: Types<'params>,
    Self: Send,
{
    fn build(
        self: Box<Self>,
        edge: edge::Sender<Self::Message>,
        graph: &mut Graph<'params, T::ThreadId>,
    ) -> Result<(), Error> {
        let left = LeftKind::ready(self.input.left, graph)?;
        let right = RightKind::ready(self.input.right, graph)?;
        let inputs = Inputs { left, right };
        let output = Single::from(edge);
        assemble::<T, _, _, _>(self.factory, inputs, output, self.options.budget, graph);
        Ok(())
    }
}
