// Poll: `via` into a side of a biunion built from a type that is no routine.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::{At, DefaultThread, Via, Writes, biunion};

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread.line(FutureRoutine::factory(forward)).input();
    let _input = head.writer()?;
    let merge = thread.biunion(|_| -> Nope { Nope });
    let _out = head.via(merge.at::<biunion::Right>())?;
    Ok(())
}
