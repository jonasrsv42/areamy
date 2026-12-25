// A poll node `via` a work node: a poll node can't own a work node.
#![allow(unused)]
// hint: to connect without owning
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::Line;
use areamy::{DefaultThread, Reads, Via, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread.line(FutureRoutine::factory(forward)).input();
    let _input = head.writer()?;
    let _out = head.via(Line::of(pass()))?.reader()?;
    Ok(())
}
