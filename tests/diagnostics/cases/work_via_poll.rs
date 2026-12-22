// A work node `via` a poll builder: a work node can't own a poll node.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::Line;
use areamy::{DefaultThread, Via, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _node = head.via(thread.line(FutureRoutine::factory(forward)))?;
    Ok(())
}
