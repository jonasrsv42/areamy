/// Where a poll node is in a flush or a close. Its Input, Work and Output phases share it.
pub(crate) enum NodeState<SignalType> {
    /// Messages flow. Input only reads in this state.
    Running,
    /// Input read a Flush and told the routine. Work polls the routine until it is done with it.
    Flushing(SignalType),
    /// The routine is done flushing. Output sends what is left and then the Flush.
    FlushReady(SignalType),
    /// Input read a Marker and woke Work, so that the routine may get a little more done first.
    /// Output sends what the routine has already made and then the Marker. It can get there before
    /// Work does, and then what that poll makes comes after the Marker. The routine never sees the
    /// Marker.
    MarkerReady(SignalType),
    /// A Flush or Marker that an edge downstream has refused so far. Input and Work wait until it
    /// is delivered, then the node is back to Running and they are woken.
    Forwarding,
    /// The last input closed, which is only read while Running. Output sends what the routine has
    /// left until an edge refuses, drops the rest and closes downstream.
    CloseReady,
    /// The node closed or failed, so every phase returns `Closed`.
    Closed,
}
