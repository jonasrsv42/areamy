//! Who to wake when a queue changes, because there is something to read or room to send again.
//!
//! Most futures are polled with the waker of the node, which we call `home`. We recognise it, so
//! parking is just a flag, and we can wake through its cheaper same-thread waker.
//!
//! But some combinators, like `FuturesUnordered`, give every branch a waker of its own to know
//! which one to poll. If we only woke the node it would poll the combinator, but the combinator
//! would not poll the branch. So those wakers we keep.

use crate::wake;
use core::mem;
use core::task::Waker;

/// Who waits on a queue. We [take](Waiters::take) them while the queue is borrowed, and
/// [wake](Awaking::wake) them after releasing it.
#[derive(Default)]
pub(crate) struct Waiters {
    /// Someone waits with the waker of the node. The queue already has that waker, so a flag is
    /// enough.
    home: bool,
    /// Wakers of branches inside combinators, without duplicates.
    others: Vec<Waker>,
}

impl Waiters {
    /// Remember `waker`, once. `home` is the waker of the node.
    pub(crate) fn park(&mut self, waker: &Waker, home: &wake::Waker) {
        if waker.will_wake(&home.sync) {
            // This only compares pointers, so it is true for every clone of the node's waker.
            self.home = true;
        } else if !self.others.iter().any(|other| other.will_wake(waker)) {
            // A branch can be polled again while it waits, and must not be recorded twice.
            self.others.push(waker.clone());
        }
    }

    /// Everyone parked, to be woken once the borrow is released. A future that still can't go on
    /// parks again when it is polled.
    pub(crate) fn take(&mut self) -> Awaking {
        Awaking {
            home: mem::take(&mut self.home),
            others: mem::take(&mut self.others),
        }
    }
}

/// The wakers we took from a queue. Wake them after releasing its borrow, since a wake may use the
/// queue again.
#[must_use = "taken waiters are lost unless woken"]
pub(crate) struct Awaking {
    home: bool,
    others: Vec<Waker>,
}

impl Awaking {
    /// `home` is the same waker as in [Waiters::park].
    pub(crate) fn wake(self, home: &wake::Waker) {
        if self.home {
            home.local.wake();
        }
        for other in self.others {
            other.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wake::mock::{counting_local_waker, counting_waker};
    use core::sync::atomic::Ordering;

    #[test]
    fn home_wakes_through_its_local_half_only() {
        let (sync, sync_count) = counting_waker();
        let (local, local_count) = counting_local_waker();
        let home = wake::Waker {
            sync: sync.sync,
            local,
        };
        let mut waiters = Waiters::default();
        waiters.park(&home.sync.clone(), &home);
        waiters.take().wake(&home);
        assert_eq!(local_count.get(), 1);
        assert_eq!(sync_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn others_are_deduped_and_all_woken() {
        let (home, _) = counting_waker();
        let (first, first_count) = counting_waker();
        let (second, second_count) = counting_waker();
        let mut waiters = Waiters::default();
        waiters.park(&first.sync, &home);
        waiters.park(&first.sync, &home);
        waiters.park(&second.sync, &home);
        waiters.take().wake(&home);
        assert_eq!(first_count.load(Ordering::SeqCst), 1);
        assert_eq!(second_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn take_leaves_nobody_behind() {
        let (sync, _) = counting_waker();
        let (local, home_count) = counting_local_waker();
        let home = wake::Waker {
            sync: sync.sync,
            local,
        };
        let (other, other_count) = counting_waker();
        let mut waiters = Waiters::default();
        waiters.park(&home.sync.clone(), &home);
        waiters.park(&other.sync, &home);
        waiters.take().wake(&home);
        waiters.take().wake(&home);
        assert_eq!(home_count.get(), 1);
        assert_eq!(other_count.load(Ordering::SeqCst), 1);
    }
}
