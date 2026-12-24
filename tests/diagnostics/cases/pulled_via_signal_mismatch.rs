// `via` from a pulled source into a line that takes another signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{self, Line, LineTypes};
use areamy::{DefaultThread, Message, Trackable, Via};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let tail: Line<'_, LineTypes<usize, usize, Trackable<usize>, DefaultThread, Pass>> =
        Line::of(pass());
    let _out = work::Pulled::of(buffer).via(tail)?;
    Ok(())
}
