use super::NodeState;
use crate::error::Error;
use crate::fatal;
use crate::node::routine;
use crate::poll::Context;
use crate::wake::LocalWaker;
use core::mem;

/// The Work phase. It gives the routine time to do its async work and notices when it is done
/// flushing. The routine wakes Output itself when it produces something.
pub(crate) struct Drive<'a, RoutineType, SignalType> {
    pub(crate) routine: &'a mut RoutineType,
    pub(crate) output: &'a LocalWaker,
    pub(crate) state: &'a mut NodeState<SignalType>,
}

impl<RoutineType: routine::Poll, SignalType> Drive<'_, RoutineType, SignalType> {
    pub(crate) fn poll(mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        match &self.state {
            NodeState::Closed | NodeState::CloseReady => Err(crate::closed!()),
            NodeState::Flushing(_) => {
                if self.poll_routine(cx)?.is_ready() {
                    let NodeState::Flushing(signal) = mem::replace(self.state, NodeState::Running)
                    else {
                        return Err(fatal!("expected Flushing state"));
                    };
                    *self.state = NodeState::FlushReady(signal);
                    // The flush is done, so Output can send what is left and then the Flush.
                    self.output.wake();
                }
                Ok(core::task::Poll::Pending)
            }
            NodeState::Running => {
                if self.poll_routine(cx)?.is_ready() {
                    return Err(fatal!(
                        "routine returned Ready without pending flush or close"
                    ));
                }
                // No wake here, since the routine wakes Output itself when it produces something.
                Ok(core::task::Poll::Pending)
            }
            NodeState::MarkerReady(_) => {
                if self.poll_routine(cx)?.is_ready() {
                    return Err(fatal!(
                        "routine returned Ready without pending flush or close"
                    ));
                }
                // The routine had its chance to hand over what it has, so Output can send that and
                // then the Marker.
                self.output.wake();
                Ok(core::task::Poll::Pending)
            }
            // Nothing for the routine to do while a signal is on its way out. If it wakes Work
            // meanwhile that wake is lost here, so Output wakes Work again when the signal is gone.
            NodeState::FlushReady(_) | NodeState::Forwarding => Ok(core::task::Poll::Pending),
        }
    }

    /// Poll the routine. It doesn't decide when the graph ends, so `Closed` from it is a fatal
    /// error.
    fn poll_routine(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        match routine::Poll::poll(self.routine, cx) {
            Ok(poll) => Ok(poll),
            Err(e) if e.is_closed() => Err(fatal!(
                "routine returned Closed error — routines must handle close, not propagate it"
            )),
            Err(e) => Err(e),
        }
    }
}
