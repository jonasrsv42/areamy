// `writer` on a line built from a type that is no routine.
#![allow(unused)]
// hint: explicit `impl LineRoutine
include!("../../../src/graph/misuse/routines.rs");
use areamy::Writes;
use areamy::work::Line;

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(Nope);
    let _input = head.writer::<usize>()?;
    Ok(())
}
