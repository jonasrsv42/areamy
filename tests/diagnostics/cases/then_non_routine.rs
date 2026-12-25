// `then` with a type that is no routine.
#![allow(unused)]
// hint: explicit `impl LineRoutine
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Pullable};

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _chain = buffer.then(Nope);
    Ok(())
}
