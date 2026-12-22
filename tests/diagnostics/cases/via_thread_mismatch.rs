// `via` into a line that lives on another thread.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::line::work::node::Node;
use areamy::work::Line;
use areamy::{DefaultThread, Trackable, Via};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let head: Line<'_, Node<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, Node<usize, usize, Trackable<&'static str>, Other, Pass>> =
        Line::of(pass());
    let _out = head.via(tail)?;
    Ok(())
}
