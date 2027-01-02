// A pull line whose routine takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Via, pull::Line};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _chain = buffer.via(Line::of(text()))?;
    Ok(())
}
