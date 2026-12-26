//! A heap of deadlines where calling one off is cheap.
//!
//! We can't cheaply take an entry out of the middle of a [BinaryHeap], so a cancelled timer leaves
//! its entry behind. Every entry points at a cell and remembers the generation the cell had. When a
//! timer fires or is cancelled we bump the generation of its cell. An entry that no longer matches
//! is dead, and we throw it away when it reaches the top.
//!
//! The price is that a cancelled timer stays in the heap until then, so cancelling many far-off
//! ones costs memory.

use super::TimerKey;
use super::key::{CellId, Generation};

use alloc::collections::BinaryHeap;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::cmp::Reverse;
use std::time::Instant;

/// One scheduled wake. A [BinaryHeap] has its largest entry on top but we want the earliest
/// deadline there, so we store these in a [Reverse].
#[derive(Clone, Copy)]
struct DeadlineEntry {
    deadline: Instant,
    cell: CellId,
    /// The one its cell had when we registered. If the cell has moved on this entry is dead.
    generation: Generation,
}

impl Ord for DeadlineEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // For the same deadline the cell and generation mean nothing. We only compare them so that
        // the order is the same every time.
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.cell.cmp(&other.cell))
            .then_with(|| self.generation.cmp(&other.generation))
    }
}

impl PartialOrd for DeadlineEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for DeadlineEntry {}

impl PartialEq for DeadlineEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

/// Room for one timer, reused once it fired or was cancelled.
struct Cell<T> {
    /// Bumped when the timer ends, so that old keys and entries don't match the next one.
    generation: Generation,
    /// `None` while vacant.
    target: Option<T>,
}

/// `T` is who to wake. We only keep it, and hand it back once the timer ends.
pub(crate) struct DeadlineHeap<T> {
    heap: BinaryHeap<Reverse<DeadlineEntry>>,
    /// Reused and never freed, so there are as many as there ever were timers at once.
    cells: Vec<Cell<T>>,
    /// The vacant ones.
    free: Vec<CellId>,
}

impl<T> DeadlineHeap<T> {
    pub(crate) fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            cells: Vec::new(),
            free: Vec::new(),
        }
    }

    /// Wake `target` at `deadline`. The same one can have many timers.
    pub(crate) fn register(&mut self, target: T, deadline: Instant) -> TimerKey {
        let cell = match self.free.pop() {
            Some(cell) => {
                self.cells[cell.index()].target = Some(target);
                cell
            }
            None => {
                // Its index is the length before the push.
                let cell = CellId::new(self.cells.len());
                self.cells.push(Cell {
                    generation: Generation::first(),
                    target: Some(target),
                });
                cell
            }
        };
        let generation = self.cells[cell.index()].generation;
        self.heap.push(Reverse(DeadlineEntry {
            deadline,
            cell,
            generation,
        }));
        TimerKey { cell, generation }
    }

    /// Call off a timer and get back who it would have woken. `None` if it already fired or was
    /// cancelled.
    pub(crate) fn cancel(&mut self, key: TimerKey) -> Option<T> {
        self.take_live(key.cell, key.generation)
    }

    /// Who a timer will wake. `None` if it already fired or was cancelled.
    pub(crate) fn target(&self, key: TimerKey) -> Option<&T> {
        if !self.is_live(key.cell, key.generation) {
            return None;
        }
        self.cells[key.cell.index()].target.as_ref()
    }

    /// Wake `target` instead, at the same deadline. Returns the one that won't be woken, which is
    /// `target` itself if the timer already ended.
    pub(crate) fn retarget(&mut self, key: TimerKey, target: T) -> Option<T> {
        if !self.is_live(key.cell, key.generation) {
            return Some(target);
        }
        self.cells[key.cell.index()].target.replace(target)
    }

    /// The earliest live deadline. Throws away the dead entries above it.
    pub(crate) fn peek(&mut self) -> Option<Instant> {
        while let Some(&Reverse(top)) = self.heap.peek() {
            if self.is_live(top.cell, top.generation) {
                return Some(top.deadline);
            }
            self.heap.pop();
        }
        None
    }

    /// Take one timer that is due by `now`, or `None` when no more are.
    pub(crate) fn pop(&mut self, now: Instant) -> Option<T> {
        while let Some(&Reverse(top)) = self.heap.peek() {
            if !self.is_live(top.cell, top.generation) {
                // Dead, so throw it away and look at the next.
                self.heap.pop();
                continue;
            }
            if top.deadline > now {
                return None;
            }
            let Reverse(entry) = self.heap.pop()?;
            return self.take_live(entry.cell, entry.generation);
        }
        None
    }

    /// True while the cell still belongs to the timer it had at `generation`.
    fn is_live(&self, cell: CellId, generation: Generation) -> bool {
        match self.cells.get(cell.index()) {
            Some(cell) => cell.generation == generation && cell.target.is_some(),
            None => false,
        }
    }

    /// End a live timer and free its cell. Returns its target, or `None` if it was already dead.
    fn take_live(&mut self, cell_id: CellId, generation: Generation) -> Option<T> {
        if !self.is_live(cell_id, generation) {
            return None;
        }
        let cell = &mut self.cells[cell_id.index()];
        let target = cell.target.take();
        // We bump when the timer ends and not when the cell is reused. That way both the old key
        // and the entry left in the heap are dead before another timer gets the cell.
        cell.generation = cell.generation.next();
        self.free.push(cell_id);
        target
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::time::Duration;

    fn at(offset_ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(offset_ms)
    }

    fn past(offset_ms: u64) -> Instant {
        Instant::now() - Duration::from_millis(offset_ms)
    }

    #[test]
    fn the_due_come_out_earliest_first_without_the_cancelled() {
        let mut heap = DeadlineHeap::new();
        let future = at(60_000);
        heap.register(3, future);
        heap.register(2, past(10));
        let cancelled = heap.register(1, past(20));
        heap.register(0, past(30));
        heap.cancel(cancelled);
        let now = Instant::now();
        assert_eq!(heap.pop(now), Some(0));
        assert_eq!(heap.pop(now), Some(2));
        assert_eq!(heap.pop(now), None);
        heap.register(4, at(90_000));
        assert_eq!(heap.peek(), Some(future));
    }

    #[test]
    fn a_deadline_of_exactly_now_fires() {
        let mut heap = DeadlineHeap::new();
        let now = Instant::now();
        heap.register(0, now);
        assert_eq!(heap.pop(now), Some(0));
    }

    #[test]
    fn a_fired_cell_is_reused_and_its_key_is_dead() {
        let mut heap = DeadlineHeap::new();
        let fired = heap.register(0, past(10));
        assert_eq!(heap.pop(Instant::now()), Some(0));
        let next = heap.register(1, at(60_000));
        assert_eq!(next.cell, fired.cell);
        assert_eq!(heap.cancel(fired), None);
        assert_eq!(heap.target(next), Some(&1));
        assert_ne!(heap.register(2, at(60_000)).cell, next.cell);
    }

    #[test]
    fn recycled_cell_ignores_stale_key_and_entry() {
        let mut heap = DeadlineHeap::new();
        let stale = heap.register(0, past(10));
        heap.cancel(stale);
        // Reuses the cell with a bumped generation.
        let fresh = heap.register(1, at(50_000));
        assert_eq!(stale.cell, fresh.cell);
        assert_ne!(stale.generation, fresh.generation);
        assert_eq!(heap.target(stale), None);
        assert_eq!(heap.retarget(stale, 2), Some(2));
        // Stale key must not kill the new occupant.
        heap.cancel(stale);
        assert!(heap.peek().is_some());
        // Stale heap entry (expired!) must not fire as the new timer.
        assert_eq!(heap.pop(Instant::now()), None);
    }
}
