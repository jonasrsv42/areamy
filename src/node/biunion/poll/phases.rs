//! A biunion the way the scheduler sees it, one [Input] for each side, [Work] and [Output]. A side
//! that the routine refuses waits alone while the other one goes on.
//!
//! - A Flush from either side flushes the routine. Neither side is read until it is through, so
//!   what the other side has queued comes after it. If both sides send one the routine is flushed
//!   twice.
//! - When one side closes the other goes on. The node closes with its last input.

use crate::edge::rotate::Rotate;
use crate::graph::{Receivable, Schedule};
use crate::message::Message;
use crate::node::biunion::poll::routine::BiunionRoutine;
use crate::node::biunion::{self, Inputs};
use crate::node::poll::NodeState;
use crate::poll::{Budget, Phase};
use crate::signal::Origin;
use crate::thread::ThreadId;
use crate::wake;
use alloc::rc::Rc;
use core::cell::RefCell;
use core::marker::PhantomData;

mod input;
mod output;
mod work;

#[cfg(test)]
mod tests;

pub use input::{Input, InputSide};
pub use output::Output;
pub use work::Work;

/// All the types of a biunion in one place, so that a phase can say `T: Types` and get the bounds
/// with it.
pub trait Types {
    type Left;
    type Right;
    type Out;
    type Signal: Origin + Clone;
    type ThreadId: ThreadId;
    type Routine: BiunionRoutine<Self::Left, Self::Right, Self::Out>;
    type LeftInlet: Receivable<Message = Message<Self::Left, Self::Signal>>;
    type RightInlet: Receivable<Message = Message<Self::Right, Self::Signal>>;
    /// Where output goes, a single edge that takes each message or several that each get a clone.
    type Output: Rotate<Message = Message<Self::Out, Self::Signal>>;
}

/// [Types] made of plain generics, so that [PhaseConstraint::phases] can infer them.
pub struct PhaseConstraint<
    LeftType,
    RightType,
    OutType,
    SignalType,
    ThreadIdType,
    RoutineType,
    LeftInletType,
    RightInletType,
    OutputType,
>(
    PhantomData<
        fn() -> (
            LeftType,
            RightType,
            OutType,
            SignalType,
            ThreadIdType,
            RoutineType,
            LeftInletType,
            RightInletType,
            OutputType,
        ),
    >,
);

impl<
    LeftType,
    RightType,
    OutType,
    SignalType,
    ThreadIdType,
    RoutineType,
    LeftInletType,
    RightInletType,
    OutputType,
> Types
    for PhaseConstraint<
        LeftType,
        RightType,
        OutType,
        SignalType,
        ThreadIdType,
        RoutineType,
        LeftInletType,
        RightInletType,
        OutputType,
    >
where
    SignalType: Origin + Clone,
    ThreadIdType: ThreadId,
    RoutineType: BiunionRoutine<LeftType, RightType, OutType>,
    LeftInletType: Receivable<Message = Message<LeftType, SignalType>>,
    RightInletType: Receivable<Message = Message<RightType, SignalType>>,
    OutputType: Rotate<Message = Message<OutType, SignalType>>,
{
    type Left = LeftType;
    type Right = RightType;
    type Out = OutType;
    type Signal = SignalType;
    type ThreadId = ThreadIdType;
    type Routine = RoutineType;
    type LeftInlet = LeftInletType;
    type RightInlet = RightInletType;
    type Output = OutputType;
}

/// What the phases share. They run one at a time on the same thread, so a [RefCell] will do.
pub(crate) struct SharedState<T: Types> {
    input: Inputs<Phase<T::LeftInlet>, Phase<T::RightInlet>>,
    /// Which sides are still open. The node ends when the last one closes.
    open: Inputs<bool, bool>,
    work: Phase<T::Routine>,
    output: Phase<T::Output>,
    state: NodeState<T::Signal>,
    budget: Budget,
}

type Shared<T> = Rc<RefCell<SharedState<T>>>;

pub struct Phases<T: Types> {
    pub inputs: Inputs<Input<T, biunion::Left>, Input<T, biunion::Right>>,
    pub work: Work<T>,
    pub output: Output<T>,
}

impl<
    LeftType,
    RightType,
    OutType,
    SignalType,
    ThreadIdType,
    RoutineType,
    LeftInletType,
    RightInletType,
    OutputType,
>
    PhaseConstraint<
        LeftType,
        RightType,
        OutType,
        SignalType,
        ThreadIdType,
        RoutineType,
        LeftInletType,
        RightInletType,
        OutputType,
    >
where
    SignalType: Origin + Clone,
    ThreadIdType: ThreadId,
    RoutineType: BiunionRoutine<LeftType, RightType, OutType>,
    LeftInletType: Receivable<Message = Message<LeftType, SignalType>>,
    RightInletType: Receivable<Message = Message<RightType, SignalType>>,
    OutputType: Rotate<Message = Message<OutType, SignalType>>,
{
    /// Also gives `output_wake` to every output edge before anything is pushed, so that one that
    /// refused a message can wake Output when it has room. We can't do it earlier, since the waker
    /// does not exist before the graph is built.
    pub fn phases(
        input: Inputs<Phase<LeftInletType>, Phase<RightInletType>>,
        work: Phase<RoutineType>,
        mut output: OutputType,
        output_wake: wake::Waker,
        budget: Budget,
    ) -> Phases<Self> {
        let waker = output_wake.local.clone();
        Schedule::schedule(&mut output, output_wake);
        let shared = Rc::new(RefCell::new(SharedState {
            input,
            open: Inputs {
                left: true,
                right: true,
            },
            work,
            output: Phase {
                target: output,
                waker,
            },
            state: NodeState::Running,
            budget,
        }));
        Phases {
            inputs: Inputs {
                left: Input::new(shared.clone()),
                right: Input::new(shared.clone()),
            },
            work: Work::new(shared.clone()),
            output: Output::new(shared),
        }
    }
}
