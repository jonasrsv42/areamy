//! Shared test fixtures for threads: a node of a closure, the ways it can end, and a panic payload
//! that panics.

use crate::Workable;
use crate::error::Error;
use crate::graph;
use crate::thread::{ThreadId, Threaded};
use crate::{closed, fatal};
use core::marker::PhantomData;
use core::mem::forget;
use core::panic::AssertUnwindSafe;
use std::panic::{catch_unwind, panic_any};

crate::thread_id!(pub ThreadA, pub ThreadB);

/// A panic payload whose drop panics, with another.
pub struct Bomb;
impl Drop for Bomb {
    fn drop(&mut self) {
        panic_any(Bomb)
    }
}

/// Runs code that has a [Bomb] in it. If one gets out we forget it, since the test harness hangs on
/// it.
#[track_caller]
pub fn defused<T>(code: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(code))
        .map_err(forget)
        .expect("no panic gets out")
}

struct Node<TurnType, ThreadIdType>(TurnType, PhantomData<ThreadIdType>);

impl<TurnType, ThreadIdType> graph::Node for Node<TurnType, ThreadIdType> {}

impl<TurnType, ThreadIdType: ThreadId> Threaded for Node<TurnType, ThreadIdType> {
    type ThreadId = ThreadIdType;
}

impl<TurnType, ThreadIdType: ThreadId> Workable for Node<TurnType, ThreadIdType>
where
    TurnType: FnMut() -> Result<(), Error> + Send,
{
    fn work(&mut self) -> Result<(), Error> {
        (self.0)()
    }
}

/// A node that calls `turn` each time it is worked.
pub fn node<ThreadIdType: ThreadId>(
    turn: impl FnMut() -> Result<(), Error> + Send,
) -> impl Workable<ThreadId = ThreadIdType> {
    Node(turn, PhantomData)
}

pub fn closes() -> Result<(), Error> {
    Err(closed!())
}

pub fn fails() -> Result<(), Error> {
    Err(fatal!("work failed"))
}

pub fn panics() -> Result<(), Error> {
    panic!("intentional panic")
}
