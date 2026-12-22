// `via` into a line with different data and a different signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::line::work::node::Node;
use areamy::work::Line;
use areamy::{DefaultThread, Trackable, Via};

fn main() -> Result<(), areamy::error::Error> {
    let head: Line<'_, Node<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, Node<String, String, Trackable<String>, DefaultThread, Text>> =
        Line::of(text());
    let _out = head.via(tail)?;
    Ok(())
}
