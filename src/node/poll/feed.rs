use super::NodeState;
use crate::error::Error;
use crate::fatal;
use crate::graph;
use crate::graph::{Inlet, Multiplicity, Receivable};
use crate::message::Message;
use crate::node::routine::{Accept, Flush, TrySend};
use crate::poll::Phase;
use crate::signal::Origin;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;
use core::ops::ControlFlow::{self, Break, Continue};

/// The Input phase of one input. It moves messages from its edge into the routine, and stops at a
/// signal until that has passed through the node.
pub(crate) struct Feed<'a, InletType: Inlet, RoutineType> {
    pub(crate) inlet: &'a mut InletType,
    /// Wakes this input, for when it has more to read than its budget allows.
    pub(crate) waker: &'a LocalWaker,
    pub(crate) open: Open<'a>,
    pub(crate) work: &'a mut Phase<RoutineType>,
    pub(crate) state: &'a mut NodeState<<InletType::Message as graph::Message>::Signal>,
    /// How many messages to take per poll before the other nodes get a turn.
    pub(crate) budget: NonZeroUsize,
}

/// Which inputs of the node are still open, seen from one of them. The node ends when the last one
/// closes.
pub(crate) struct Open<'a> {
    /// False once the edge of this input has closed.
    pub(crate) this: &'a mut bool,
    /// True while any other input is open, so that this one closing does not end the node.
    pub(crate) others: bool,
}

impl<InletType, RoutineType, DataType, SignalType> Feed<'_, InletType, RoutineType>
where
    InletType: Receivable<Message = Message<DataType, SignalType>>,
    SignalType: Origin,
    RoutineType: Flush,
{
    /// Feed the routine, a held message first. Whenever we stop somebody has to wake us again,
    /// otherwise the node stalls:
    ///
    /// - The edge is empty, then the next push into it does, or its close.
    /// - We read a signal, then Output does once the signal is out.
    /// - The routine is full, then the routine does when it has room.
    /// - We spent our budget, then we do it ourselves.
    ///
    /// Only a closed input needs no wake, since there is nothing more to read.
    pub(crate) fn drain<M>(mut self, held: &mut Option<DataType>) -> Result<(), Error>
    where
        M: Multiplicity,
        RoutineType: TrySend<DataType, M>,
    {
        if self.retry::<M>(held)?.is_break() {
            return Ok(());
        }
        // Nothing more comes from a closed input, and we have already counted its close.
        if !*self.open.this {
            return Ok(());
        }
        for _ in 0..self.budget.get() {
            if self.recv::<M>(held)?.is_break() {
                return Ok(());
            }
        }
        // The budget is spent but the edge may have more, so wake ourselves to go on later.
        self.waker.wake();
        Ok(())
    }

    /// Try the held message again before we read anything new, so that nothing overtakes it.
    fn retry<M>(&mut self, held: &mut Option<DataType>) -> Result<ControlFlow<()>, Error>
    where
        M: Multiplicity,
        RoutineType: TrySend<DataType, M>,
    {
        let Some(data) = held.take() else {
            return Ok(Continue(()));
        };
        let Some(data) = self.offer::<M>(data)? else {
            return Ok(Continue(()));
        };
        self.hold(data, held);
        Ok(Break(()))
    }

    /// Take one message from the edge and handle it. `Break` means that we are done reading for
    /// now.
    fn recv<M>(&mut self, held: &mut Option<DataType>) -> Result<ControlFlow<()>, Error>
    where
        M: Multiplicity,
        RoutineType: TrySend<DataType, M>,
    {
        match self.inlet.try_recv() {
            Ok(Some(Message::Data(data))) => match self.offer::<M>(data)? {
                None => Ok(Continue(())),
                Some(data) => {
                    self.hold(data, held);
                    Ok(Break(()))
                }
            },
            Ok(Some(Message::Flush(signal))) => {
                self.flushing(signal)?;
                Ok(Break(()))
            }
            Ok(Some(Message::Marker(signal))) => {
                self.marker_ready(signal);
                Ok(Break(()))
            }
            Ok(None) => Ok(Break(())),
            Err(e) if e.is_closed() => {
                self.close();
                Ok(Break(()))
            }
            Err(e) => Err(e),
        }
    }

    /// Keep a refused message until the routine wakes this input. Nothing is read past it, not even
    /// a close, so a Flush queued in front of the close still gets through.
    fn hold(&mut self, data: DataType, held: &mut Option<DataType>) {
        *held = Some(data);
    }

    /// Offer data to input `M` of the routine, and get it back if the routine is full. A routine
    /// doesn't decide when the graph ends, so `Closed` from it is a fatal error.
    fn offer<M>(&mut self, data: DataType) -> Result<Option<DataType>, Error>
    where
        M: Multiplicity,
        RoutineType: TrySend<DataType, M>,
    {
        match TrySend::<DataType, M>::try_send(&mut self.work.target, data) {
            Ok(Accept::Accepted) => Ok(None),
            Ok(Accept::Full(data)) => Ok(Some(data)),
            Err(e) if e.is_closed() => Err(fatal!(
                "routine returned Closed from try_send — routines must handle close, not propagate it"
            )),
            Err(e) => Err(e),
        }
    }

    fn flushing(&mut self, signal: SignalType) -> Result<(), Error> {
        self.work.target.flush()?;
        *self.state = NodeState::Flushing(signal);
        // The flush is done once the routine returns `Ready`, so wake Work to poll it.
        self.work.waker.wake();
        Ok(())
    }

    fn marker_ready(&mut self, signal: SignalType) {
        *self.state = NodeState::MarkerReady(signal);
        // Wake Work so that the routine may get a little more done. Output can still get there
        // first, and then what that poll makes comes after the Marker.
        self.work.waker.wake();
    }

    /// This input is done, and with the last input the node is too. Closing is fast, so there is no
    /// flush and the routine is not polled again. We wake Work so that it sees the close, and the
    /// Input phase of the node wakes the others.
    fn close(&mut self) {
        *self.open.this = false;
        if self.open.others {
            return;
        }
        *self.state = NodeState::CloseReady;
        self.work.waker.wake();
    }
}
