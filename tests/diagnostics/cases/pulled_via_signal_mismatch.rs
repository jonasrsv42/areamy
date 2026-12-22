// `via` from a pulled source into a line that takes another signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::line::work::node::Node;
use areamy::work::{self, Line};
use areamy::{DefaultThread, Trackable, Via};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<usize, Trackable<&'static str>, DefaultThread>::new();
    let tail: Line<'_, Node<usize, usize, Trackable<usize>, DefaultThread, Pass>> =
        Line::of(pass());
    let _out = work::Pulled::of(buffer).via(tail)?;
    Ok(())
}
