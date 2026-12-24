// `pushes` to a receiver of the same data and a different signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Line, LineConstraint};
use areamy::{DefaultThread, Message, Pushes, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let mut head: Line<'_, LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let receiver = areamy::sync::Receiver::<Message<usize, Trackable<usize>>>::new();
    head.pushes(&receiver)?;
    Ok(())
}
