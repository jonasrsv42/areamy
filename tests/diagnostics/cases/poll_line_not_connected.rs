// Poll: a line added to its thread without an input.
#![allow(unused)]
// hint: input is not connected
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Trackable, poll};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let line = thread.line::<_, _, Trackable<&'static str>, _, _, _>(forward);
    thread.add(line);
    Ok(())
}
