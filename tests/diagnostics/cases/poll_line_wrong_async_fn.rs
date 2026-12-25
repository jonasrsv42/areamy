// Poll: a line from an async fn that takes no output.
#![allow(unused)]
// hint: pass an `async fn` from the node's input to its output
use areamy::poll::{self, future::Receiver};
use areamy::{DefaultThread, Writes};

async fn sink(_input: Receiver<usize>) -> Result<(), areamy::error::Error> {
    Ok(())
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let node = thread.line(sink).input();
    let _input = node.writer::<usize>()?;
    Ok(())
}
