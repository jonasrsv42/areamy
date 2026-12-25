// `via` into a line built from a type that is no routine.
#![allow(unused)]
// hint: explicit `impl LineRoutine
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Reads, Via, Writes};

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _out = head.via(Line::of(Nope))?.reader()?;
    Ok(())
}
