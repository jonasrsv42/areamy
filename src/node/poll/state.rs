/// A poll node's flush and close lifecycle, shared by its Input, Work and Output phases.
pub(crate) enum NodeState<SignalType> {
    /// Input feeds the routine, Drive polls it, Output drains it. The only state Input reads in.
    Running,
    /// Input read a Flush and called `routine.flush()`; Drive polls until the routine is Ready.
    Flushing(SignalType),
    /// The routine finished its flush; Output drains what is left, then forwards the Flush.
    FlushReady(SignalType),
    /// Input read a Marker. The routine gets one poll to hand over what it has, then Output drains
    /// it and forwards the Marker. The routine never sees it.
    MarkerReady(SignalType),
    /// A Flush or Marker that an edge downstream has refused so far. Input and Drive wait until it
    /// is delivered, then they are woken and we are back to Running.
    Forwarding,
    /// The last input closed, which we only read while Running. Output sends what the routine has
    /// left until an edge refuses, drops the rest and closes downstream.
    CloseReady,
    /// Closed, or failed: every phase returns `Closed`.
    Closed,
}
