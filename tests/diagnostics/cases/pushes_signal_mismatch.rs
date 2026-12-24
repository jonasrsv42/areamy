// `pushes` to a line with the same data and a different signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Line, LineConstraint};
use areamy::{DefaultThread, Pushes, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let mut head: Line<'_, LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, LineConstraint<usize, usize, Trackable<usize>, DefaultThread, Pass>> =
        Line::of(pass());
    head.pushes(&tail)?;
    Ok(())
}
