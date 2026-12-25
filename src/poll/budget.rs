use core::num::NonZeroUsize;

/// How many messages a node moves in one poll before it lets the others run, unless you set a
/// [Budget]. If there is more to do it wakes itself, so nothing is left behind.
///
/// The answer to life, the universe and fair scheduling: enough to amortise a poll's fixed
/// cost, few enough that no node hogs the thread. Don't panic.
pub const BUDGET: usize = 42;

/// How many messages a node may take in and send out per poll, before it lets the others on its
/// thread run. With two inputs each of them may take that many. It can't be zero, since then the
/// node would wake itself forever and get nothing done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub(crate) input: NonZeroUsize,
    pub(crate) output: NonZeroUsize,
}

impl Budget {
    /// [BUDGET] for both.
    pub const DEFAULT: Self = {
        let budget = match NonZeroUsize::new(BUDGET) {
            Some(budget) => budget,
            None => NonZeroUsize::MIN,
        };
        Budget {
            input: budget,
            output: budget,
        }
    };

    pub fn input(mut self, budget: NonZeroUsize) -> Self {
        self.input = budget;
        self
    }

    pub fn output(mut self, budget: NonZeroUsize) -> Self {
        self.output = budget;
        self
    }
}

impl Default for Budget {
    fn default() -> Self {
        Self::DEFAULT
    }
}
