// `pushes` to a line with the same data and a different signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::line::work::node::Node;
use areamy::work::Line;
use areamy::{DefaultThread, Pushes, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let mut head: Line<'_, Node<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, Node<usize, usize, Trackable<String>, DefaultThread, Pass>> =
        Line::of(pass());
    head.pushes(&tail)?;
    Ok(())
}
