// Poll: `sink` given a sender of different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::{DefaultThread, Trackable, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread.line(FutureRoutine::factory(forward)).input();
    let _input = head.writer()?;
    let receiver = areamy::sync::Receiver::<String, Trackable<&'static str>>::new();
    let _head = head.sink(receiver.sender());
    Ok(())
}
