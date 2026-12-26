//! A timer wakes the waker its future was last polled with. So it also ends a wait in a combinator
//! like `FuturesUnordered`, which gives every branch a waker and only polls the ones it saw woken.

use super::{SHORT, finishes};
use crate::poll::{Either, race, sleep};
use crate::tests::mock::Branch;
use core::future::ready;

#[test]
fn a_sleep_wakes_the_branch_it_is_in() {
    assert!(finishes(|_, _| Branch::new(sleep(SHORT))));
}

#[test]
fn a_timed_recv_wakes_the_branch_it_is_in() {
    assert!(finishes(|input, _| Branch::new(async move {
        input.recv_with_timeout(SHORT).await.map(drop)
    })));
}

#[test]
fn a_timed_send_wakes_the_branch_it_is_in() {
    assert!(finishes(|_, output| Branch::new(async move {
        // Nobody reads the output, so soon there is no room.
        while output.send_with_timeout(0, SHORT).await?.is_none() {}
        Ok(())
    })));
}

#[test]
fn a_sleep_that_moves_into_a_branch_wakes_the_branch() {
    assert!(finishes(|_, _| async {
        let mut sleep = Box::pin(sleep(SHORT));
        // One poll with the waker of the node.
        match race(&mut sleep, ready(())).await {
            Either::Left(slept) => slept,
            Either::Right(()) => Branch::new(sleep).await,
        }
    }));
}
