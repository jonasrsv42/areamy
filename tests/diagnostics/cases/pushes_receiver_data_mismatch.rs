// `pushes` to a receiver of different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Pushes, Trackable, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut head = Line::of(pass());
    let _input = head.writer()?;
    let receiver = areamy::sync::Receiver::<String, Trackable<&'static str>>::new();
    head.pushes(&receiver)?;
    Ok(())
}
