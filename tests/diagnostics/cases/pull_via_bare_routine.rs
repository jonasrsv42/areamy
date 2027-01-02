// A routine where a pull line should be.
#![allow(unused)]
// hint: wrap it
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Via};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _chain = buffer.via(pass())?;
    Ok(())
}
