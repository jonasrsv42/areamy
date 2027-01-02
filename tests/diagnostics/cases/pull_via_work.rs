// A pull chain straight into a work node, without `Pulled`.
#![allow(unused)]
// hint: Pulled
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Via, work};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _line = buffer.via(work::Line::of(pass()))?;
    Ok(())
}
