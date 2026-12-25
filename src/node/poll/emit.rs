use super::{NodeState, closed_is_fatal};
use crate::edge::deadlock::{parked, resumed};
use crate::edge::rotate::{Rotate, Rotation};
use crate::error::Error;
use crate::fatal;
use crate::graph;
use crate::graph::Multiplicity;
use crate::message::Message;
use crate::node::routine::Next;
use crate::poll::Context;
use crate::poll::Phase;
use crate::signal::Origin;
use crate::wake::LocalWaker;
use core::any::type_name;
use core::mem;
use core::num::NonZeroUsize;

/// The Output phase. It sends what the routine has made downstream, and then any signal waiting
/// behind it.
///
/// It never blocks. A refused message is held and nothing else is sent before it, so order is kept.
/// The edge that refused it wakes Output to try again.
pub(crate) struct Emit<'a, RoutineType, OutputType: Rotate> {
    pub(crate) routine: &'a mut RoutineType,
    pub(crate) output: &'a mut Phase<OutputType>,
    /// Wakes the inputs of the node, which don't read anything while a signal is on its way out.
    pub(crate) inputs: &'a [&'a LocalWaker],
    pub(crate) work: &'a LocalWaker,
    pub(crate) state: &'a mut NodeState<<OutputType::Message as graph::Message>::Signal>,
    /// How many messages to send per poll before the other nodes get a turn.
    pub(crate) budget: NonZeroUsize,
}

/// Why we stopped sending.
enum Drained {
    /// The routine has nothing more, and no message is held.
    Done,
    /// An edge was full. It wakes Output when it has room.
    Parked,
    /// The budget is spent. Output has woken itself to go on later.
    Yielded,
}

impl<RoutineType, OutputType, DataType, SignalType> Emit<'_, RoutineType, OutputType>
where
    OutputType: Rotate<Message = Message<DataType, SignalType>>,
    SignalType: Origin,
{
    pub(crate) fn poll<M>(mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error>
    where
        M: Multiplicity,
        RoutineType: Next<DataType, M>,
    {
        let result = self.step::<M>();
        if result.is_err() {
            // If the edge downstream has closed then only Output ends. So we tell the other phases,
            // otherwise they could wait forever.
            self.close();
        }
        result
    }

    fn step<M>(&mut self) -> Result<core::task::Poll<()>, Error>
    where
        M: Multiplicity,
        RoutineType: Next<DataType, M>,
    {
        match &self.state {
            NodeState::Closed => Err(crate::closed!()),
            NodeState::FlushReady(_) | NodeState::MarkerReady(_) => {
                // What the routine has made goes out before the signal.
                if !matches!(self.drain::<M>()?, Drained::Done) {
                    return Ok(core::task::Poll::Pending);
                }
                // We matched the state just above, so this only moves the signal out of it.
                let signal = match mem::replace(self.state, NodeState::Forwarding) {
                    NodeState::FlushReady(signal) => Message::Flush(signal),
                    NodeState::MarkerReady(signal) => Message::Marker(signal),
                    _ => return Err(fatal!("expected FlushReady or MarkerReady state")),
                };
                if self.start(signal)? == Rotation::Complete {
                    self.running();
                }
                Ok(core::task::Poll::Pending)
            }
            NodeState::Forwarding => {
                if self.settled()? {
                    self.running();
                }
                Ok(core::task::Poll::Pending)
            }
            NodeState::CloseReady => {
                // Closing is fast. What the routine has made goes out a budget at a time until an
                // edge refuses, and then that message and everything after it are dropped.
                if matches!(self.drain::<M>()?, Drained::Yielded) {
                    return Ok(core::task::Poll::Pending);
                }
                self.output.target.close()?;
                Err(crate::closed!())
            }
            NodeState::Running | NodeState::Flushing(_) => {
                let _ = self.drain::<M>()?;
                Ok(core::task::Poll::Pending)
            }
        }
    }

    /// Send the held message if there is one, and then at most `budget` more from output `M` of the
    /// routine.
    fn drain<M>(&mut self) -> Result<Drained, Error>
    where
        M: Multiplicity,
        RoutineType: Next<DataType, M>,
    {
        if !self.settled()? {
            return Ok(Drained::Parked);
        }
        for _ in 0..self.budget.get() {
            let next =
                Next::<DataType, M>::next(self.routine).map_err(closed_is_fatal::<RoutineType>)?;
            let Some(out) = next else {
                return Ok(Drained::Done);
            };
            if self.start(Message::Data(out))?.is_suspended() {
                return Ok(Drained::Parked);
            }
        }
        // The budget is spent but the routine may have more, so wake Output again and let the
        // others run first.
        self.output.waker.wake();
        Ok(Drained::Yielded)
    }

    /// Try the held message again. True if nothing is held after.
    fn settled(&mut self) -> Result<bool, Error> {
        let held = self.output.target.suspended();
        let rotation = self.output.target.retry()?;
        self.log(held, rotation);
        Ok(rotation == Rotation::Complete)
    }

    /// Send a new message. It is an error to call this while one is held.
    fn start(&mut self, message: OutputType::Message) -> Result<Rotation, Error> {
        let rotation = self.output.target.rotate(message)?;
        self.log(None, rotation);
        Ok(rotation)
    }

    /// Logs for finding stalls. A "parked" that never gets its "resumed" is one.
    fn log(&self, held: Option<usize>, rotation: Rotation) {
        let node = type_name::<RoutineType>();
        match (held, rotation) {
            (Some(edge), Rotation::Complete) => resumed(node, edge),
            (Some(edge), Rotation::Suspended(next)) if edge != next => {
                resumed(node, edge);
                parked(node, next);
            }
            (None, Rotation::Suspended(edge)) => parked(node, edge),
            _ => {}
        }
    }

    /// The signal is out, so back to normal. We wake the inputs and Work, since a wake they got
    /// while the signal waited did nothing.
    fn running(&mut self) {
        *self.state = NodeState::Running;
        self.wake_inputs();
        self.work.wake();
    }

    fn wake_inputs(&self) {
        for input in self.inputs {
            input.wake();
        }
    }

    /// Close the node, and wake the other phases so that they end too.
    fn close(&mut self) {
        *self.state = NodeState::Closed;
        self.wake_inputs();
        self.work.wake();
    }
}
