use super::{Shared, SharedState, Types};
use crate::error::Error;
use crate::graph::Unary;
use crate::node::poll::Emit;
use crate::poll::Context;
use crate::poll::Pollable;
use crate::thread::Threaded;

/// Sends what the routine has made downstream, then any signal behind it.
pub struct Output<T: Types> {
    shared: Shared<T>,
}

impl<T: Types> Output<T> {
    pub(super) fn new(shared: Shared<T>) -> Self {
        Self { shared }
    }
}

impl<T: Types> Threaded for Output<T> {
    type ThreadId = T::ThreadId;
}

impl<T: Types> Pollable for Output<T> {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        let mut s = self
            .shared
            .try_borrow_mut()
            .map_err(|_| crate::fatal!("node state borrowed reentrantly"))?;
        let SharedState {
            input,
            work,
            output,
            state,
            budget,
            ..
        } = &mut *s;
        Emit {
            routine: &mut work.target,
            output,
            inputs: &[&input.left.waker, &input.right.waker],
            work: &work.waker,
            state,
            budget: budget.output,
        }
        .poll::<Unary>(cx)
    }
}
