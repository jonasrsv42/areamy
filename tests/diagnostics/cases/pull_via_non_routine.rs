// A pull line of a type that is no routine. The lines after it shouldn't each
// repeat the error.
#![allow(unused)]
// hint: explicit `impl LineRoutine
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Via, pull::Line};

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _chain = buffer
        .via(Line::of(Nope))?
        .via(Line::of(pass()))?
        .via(Line::of(pass()))?
        .via(Line::of(pass()))?;
    Ok(())
}
