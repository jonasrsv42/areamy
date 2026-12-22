// Poll: `pushes` to a work line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::Line;
use areamy::{DefaultThread, Pushes, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let mut head = thread
        .line(FutureRoutine::factory(forward))
        .input()
        .output();
    let _input = head.writer()?;
    head.pushes(&Line::of(text()))?;
    Ok(())
}
