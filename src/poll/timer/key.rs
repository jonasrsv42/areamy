/// Index into the deadline heap's cell table. Transparent newtype so
/// cell indices can't be mixed up with node ids or other counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub(crate) struct CellId(usize);

impl CellId {
    pub(crate) fn new(index: usize) -> Self {
        Self(index)
    }

    pub(crate) fn index(self) -> usize {
        self.0
    }
}

/// Cell reuse counter — the ABA guard for recycled cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub(crate) struct Generation(u64);

impl Generation {
    pub(crate) fn first() -> Self {
        Self(0)
    }

    /// Wraps. A key would have to outlive 2^64 reuses of its cell to be mistaken for a live one.
    pub(crate) fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

/// The ticket for one timer. It is void once the timer fired or was cancelled, also if its cell is
/// used for another timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimerKey {
    pub(crate) cell: CellId,
    pub(crate) generation: Generation,
}
