use super::{Shared, SharedState, Types};
use crate::error::Error;
use crate::graph::marker::{Connection, Unary};
use crate::node::poll::Emit;
use crate::poll::Context;
use crate::poll::Pollable;
use crate::thread::Threaded;

/// Output phase: drains routine output, forwards flush/close signals.
pub struct Output<T: Types> {
    pub(crate) shared: Shared<T>,
}

impl<T: Types> Output<T> {
    pub(super) fn new(shared: Shared<T>) -> Self {
        Self { shared }
    }
}

impl<T: Types> Connection for Output<T> {}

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
            inputs: &[&input.waker],
            work: &work.waker,
            state,
            budget: budget.output,
        }
        .poll::<Unary>(cx)
    }
}
