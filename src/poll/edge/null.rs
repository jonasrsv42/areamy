//! No-op sink. Discards all data pushed to it.
//!
//! Used as output for sink nodes (no downstream consumers): given to `.sink(..)`, and
//! what a [`Deferred`](super::traits::Deferred) output pushes into.

use crate::error::Error;
use crate::graph::marker::Connection;
use crate::graph::{self, Closeable, Outlet, Schedule, TryPush, TryPushable};
use crate::wake;
use core::marker::PhantomData;

/// No-op sink. Discards all data pushed to it.
pub struct Null<MessageType>(PhantomData<fn() -> MessageType>);

impl<MessageType: graph::Message> Null<MessageType> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<MessageType: graph::Message> Default for Null<MessageType> {
    fn default() -> Self {
        Self::new()
    }
}

impl<MessageType> Connection for Null<MessageType> {}

impl<MessageType: graph::Message> Outlet for Null<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Null<MessageType> {
    fn try_push(&mut self, _msg: MessageType) -> Result<TryPush<MessageType>, Error> {
        Ok(TryPush::Pushed)
    }
}

/// Never refuses, so it never owes a wake: the waker is dropped.
impl<MessageType> Schedule for Null<MessageType> {
    fn schedule(&mut self, _waker: wake::Waker) {}
}

impl<MessageType> Closeable for Null<MessageType> {
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}
