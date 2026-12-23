// `pushes` from a pulled source to a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{self, Line};
use areamy::{DefaultThread, Message, Pushes};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let mut pulled = work::Pulled::of(buffer);
    pulled.pushes(&Line::of(text()))?;
    Ok(())
}
