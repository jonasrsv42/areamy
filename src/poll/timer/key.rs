/// Which cell of the deadline heap. A type of its own, so that we can't mix it up with other numbers.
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

/// Counts how often a cell was reused, so that an old key doesn't match the next timer.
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

/// Identifies one timer, to cancel it with. Once the timer fired or was cancelled the key matches
/// nothing, also if its cell is used for another timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimerKey {
    pub(crate) cell: CellId,
    pub(crate) generation: Generation,
}
