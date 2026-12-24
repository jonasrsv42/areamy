// `via` into a line with different data and a different signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Line, LineConstraint};
use areamy::{DefaultThread, Trackable, Via};

fn main() -> Result<(), areamy::error::Error> {
    let head: Line<'_, LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, LineConstraint<String, String, Trackable<usize>, DefaultThread, Text>> =
        Line::of(text());
    let _out = head.via(tail)?;
    Ok(())
}
