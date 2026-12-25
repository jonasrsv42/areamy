//! Shared test fixtures for threads: workables that close, fail or panic, on any thread, and a
//! panic payload that panics.

use crate::Workable;
use crate::error::Error;
use crate::graph;
use crate::thread::{ThreadId, Threaded};
use crate::{closed, fatal};
use core::marker::PhantomData;
use std::panic::panic_any;

crate::thread_id!(pub ThreadA, pub ThreadB);

/// A panic payload whose drop panics, with another.
pub struct Bomb;
impl Drop for Bomb {
    fn drop(&mut self) {
        panic_any(Bomb)
    }
}

pub struct ImmediateClose<T>(PhantomData<T>);
impl<T> ImmediateClose<T> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}
impl<T> graph::Node for ImmediateClose<T> {}
impl<T: ThreadId> Threaded for ImmediateClose<T> {
    type ThreadId = T;
}

impl<T: ThreadId> Workable for ImmediateClose<T> {
    fn work(&mut self) -> Result<(), Error> {
        Err(closed!())
    }
}

pub struct WorkError<T>(PhantomData<T>);
impl<T> WorkError<T> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}
impl<T> graph::Node for WorkError<T> {}
impl<T: ThreadId> Threaded for WorkError<T> {
    type ThreadId = T;
}

impl<T: ThreadId> Workable for WorkError<T> {
    fn work(&mut self) -> Result<(), Error> {
        Err(fatal!("work failed"))
    }
}

pub struct Panicker<T>(PhantomData<T>);
impl<T> Panicker<T> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}
impl<T> graph::Node for Panicker<T> {}
impl<T: ThreadId> Threaded for Panicker<T> {
    type ThreadId = T;
}

impl<T: ThreadId> Workable for Panicker<T> {
    fn work(&mut self) -> Result<(), Error> {
        panic!("intentional panic");
    }
}
