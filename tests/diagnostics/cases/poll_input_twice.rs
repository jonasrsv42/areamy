// Poll: `.input()` on a line whose input is wired.
#![allow(unused)]
// hint: Line<'params, Deferred, OutKind, T>
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, poll};

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let _head = thread.line(forward).input().input();
    Ok(())
}
