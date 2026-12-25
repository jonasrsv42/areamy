//! A line the way the scheduler sees it. [Input], [Work] and [Output] are polled one by one, each
//! only when woken. That way a slow consumer stalls the output, while the routine can go on with
//! its I/O.
//!
//! # Close vs Flush
//!
//! A Flush lets the routine finish and delivers everything. Close is the fast way out. We send what
//! the routine has ready until an edge refuses, and drop the rest together with the routine. So the
//! `Drop` of a routine is the place to cancel async work that is still running.
//!
//! A close is only read after everything queued in front of it. So if you need all of your output,
//! flush before you close.
//!
//! # Marker ordering
//!
//! A Marker goes out after the data the routine has already made. An async routine may still be
//! working on earlier input at that point, and what it makes of that comes after the Marker. Use a
//! Flush if that matters to you.

use crate::edge::rotate::Rotate;
use crate::graph::{Receivable, Schedule};
use crate::message::Message;
use crate::node::line::poll::routine::LineRoutine;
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

pub use input::Input;
pub use output::Output;
pub use work::Work;

/// The types one line node is built from. Bounds live here once, so phases take a single
/// `T: Types`.
pub trait Types {
    type In;
    type Out;
    type Signal: Origin + Clone;
    type ThreadId: ThreadId;
    type Routine: LineRoutine<Self::In, Self::Out>;
    type Inlet: Receivable<Message = Message<Self::In, Self::Signal>>;
    /// Where output goes, a single edge that takes each message or several that each get a clone.
    type Output: Rotate<Message = Message<Self::Out, Self::Signal>>;
}

/// Never created, it only carries the types so that [PhaseConstraint::phases] can infer them.
pub struct PhaseConstraint<
    InType,
    OutType,
    SignalType,
    ThreadIdType,
    RoutineType,
    InletType,
    OutputType,
>(
    PhantomData<
        fn() -> (
            InType,
            OutType,
            SignalType,
            ThreadIdType,
            RoutineType,
            InletType,
            OutputType,
        ),
    >,
);

impl<InType, OutType, SignalType, ThreadIdType, RoutineType, InletType, OutputType> Types
    for PhaseConstraint<
        InType,
        OutType,
        SignalType,
        ThreadIdType,
        RoutineType,
        InletType,
        OutputType,
    >
where
    SignalType: Origin + Clone,
    ThreadIdType: ThreadId,
    RoutineType: LineRoutine<InType, OutType>,
    InletType: Receivable<Message = Message<InType, SignalType>>,
    OutputType: Rotate<Message = Message<OutType, SignalType>>,
{
    type In = InType;
    type Out = OutType;
    type Signal = SignalType;
    type ThreadId = ThreadIdType;
    type Routine = RoutineType;
    type Inlet = InletType;
    type Output = OutputType;
}

/// What the phases share. They run one at a time on the same thread, so a [RefCell] will do.
pub(crate) struct SharedState<T: Types> {
    input: Phase<T::Inlet>,
    /// The input still feeds the node; cleared once its edge closes.
    open: bool,
    work: Phase<T::Routine>,
    output: Phase<T::Output>,
    state: NodeState<T::Signal>,
    budget: Budget,
}

type Shared<T> = Rc<RefCell<SharedState<T>>>;

pub type Phases<T> = (Input<T>, Work<T>, Output<T>);

impl<InType, OutType, SignalType, ThreadIdType, RoutineType, InletType, OutputType>
    PhaseConstraint<InType, OutType, SignalType, ThreadIdType, RoutineType, InletType, OutputType>
where
    SignalType: Origin + Clone,
    ThreadIdType: ThreadId,
    RoutineType: LineRoutine<InType, OutType>,
    InletType: Receivable<Message = Message<InType, SignalType>>,
    OutputType: Rotate<Message = Message<OutType, SignalType>>,
{
    /// Also gives `output_wake` to every output edge before anything is pushed, so that one that
    /// refused a message can wake us when it has room. We can't do it earlier, as the waker does
    /// not exist before the graph is built.
    pub fn phases(
        input: Phase<InletType>,
        work: Phase<RoutineType>,
        mut output: OutputType,
        output_wake: wake::Waker,
        budget: Budget,
    ) -> Phases<Self> {
        let waker = output_wake.local.clone();
        Schedule::schedule(&mut output, output_wake);
        let shared = Rc::new(RefCell::new(SharedState {
            input,
            open: true,
            work,
            output: Phase {
                target: output,
                waker,
            },
            state: NodeState::Running,
            budget,
        }));
        (
            Input::new(shared.clone()),
            Work::new(shared.clone()),
            Output::new(shared),
        )
    }
}
