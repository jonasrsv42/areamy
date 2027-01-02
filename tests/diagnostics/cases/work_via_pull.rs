// A work node before a pull line.
#![allow(unused)]
// hint: can't be pulled
include!("../../../src/graph/misuse/routines.rs");
use areamy::{Via, pull, work};

fn main() -> Result<(), areamy::error::Error> {
    let _chain = work::Line::of(pass()).via(pull::Line::of(pass()))?;
    Ok(())
}
