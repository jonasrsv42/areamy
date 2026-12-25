use super::{NodeState, Shared, SharedState, Types};
use crate::error::Error;
use crate::node::biunion;
use crate::node::poll::{Feed, Open};
use crate::poll::Context;
use crate::poll::Pollable;
use crate::thread::Threaded;

/// Connects a side to its type of data, `T::Left` for `Left` and `T::Right` for `Right`.
pub trait InputSide<T: Types>: biunion::Side {
    type Data;
}

/// Both sides feed the routine in the same way, but each from its own fields of the state.
pub(super) trait Feeding<T: Types>: InputSide<T> {
    /// Feed the routine from this side. If that ended the node we wake Output, so that it drains
    /// and closes downstream, and the other side so that it returns `Closed`.
    fn drain(state: &mut SharedState<T>, held: &mut Option<Self::Data>) -> Result<(), Error>;
}

impl<T: Types> InputSide<T> for biunion::Left {
    type Data = T::Left;
}

impl<T: Types> InputSide<T> for biunion::Right {
    type Data = T::Right;
}

impl<T: Types> Feeding<T> for biunion::Left {
    fn drain(state: &mut SharedState<T>, held: &mut Option<T::Left>) -> Result<(), Error> {
        let SharedState {
            input,
            open,
            work,
            output,
            state,
            budget,
        } = state;
        Feed {
            inlet: &mut input.left.target,
            waker: &input.left.waker,
            open: Open {
                this: &mut open.left,
                others: open.right,
            },
            work,
            state,
            budget: budget.input,
        }
        .drain::<biunion::Left>(held)?;
        if matches!(state, NodeState::CloseReady) {
            output.waker.wake();
            input.right.waker.wake();
        }
        Ok(())
    }
}

impl<T: Types> Feeding<T> for biunion::Right {
    fn drain(state: &mut SharedState<T>, held: &mut Option<T::Right>) -> Result<(), Error> {
        let SharedState {
            input,
            open,
            work,
            output,
            state,
            budget,
        } = state;
        Feed {
            inlet: &mut input.right.target,
            waker: &input.right.waker,
            open: Open {
                this: &mut open.right,
                others: open.left,
            },
            work,
            state,
            budget: budget.input,
        }
        .drain::<biunion::Right>(held)?;
        if matches!(state, NodeState::CloseReady) {
            output.waker.wake();
            input.left.waker.wake();
        }
        Ok(())
    }
}

/// Moves messages from the edge of side `S` into the routine.
pub struct Input<T: Types, S: InputSide<T>> {
    shared: Shared<T>,
    /// A message the routine refused. We retry it before reading anything new, signals included, so
    /// that order is kept. If the other side starts a flush meanwhile, Output wakes this one when
    /// that is through.
    held: Option<S::Data>,
}

impl<T: Types, S: InputSide<T>> Input<T, S> {
    pub(super) fn new(shared: Shared<T>) -> Self {
        Self { shared, held: None }
    }
}

impl<T: Types, S: InputSide<T>> Threaded for Input<T, S> {
    type ThreadId = T::ThreadId;
}

impl<T: Types, S: Feeding<T>> Pollable for Input<T, S> {
    fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        let mut s = self
            .shared
            .try_borrow_mut()
            .map_err(|_| crate::fatal!("node state borrowed reentrantly"))?;
        match &s.state {
            NodeState::Closed | NodeState::CloseReady => Err(crate::closed!()),
            NodeState::Running => {
                S::drain(&mut s, &mut self.held)?;
                if matches!(s.state, NodeState::CloseReady) {
                    return Err(crate::closed!());
                }
                Ok(core::task::Poll::Pending)
            }
            // Input reads nothing until Output has sent the signal and set the state back to
            // Running.
            NodeState::Flushing(_)
            | NodeState::FlushReady(_)
            | NodeState::MarkerReady(_)
            | NodeState::Forwarding => Ok(core::task::Poll::Pending),
        }
    }
}
