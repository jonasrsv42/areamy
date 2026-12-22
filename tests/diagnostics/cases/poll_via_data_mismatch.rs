// Poll: `via` into a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::{DefaultThread, Via, Writes};

fn forward_text(
    _input: areamy::poll::future::input::Receiver<String>,
    _output: areamy::poll::future::output::Sender<String>,
) -> BoxFuture {
    Box::pin(async move { Ok(()) })
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread.line(FutureRoutine::factory(forward)).input();
    let _input = head.writer()?;
    let tail = thread.line(FutureRoutine::factory(forward_text));
    let _out = head.via(tail)?;
    Ok(())
}
