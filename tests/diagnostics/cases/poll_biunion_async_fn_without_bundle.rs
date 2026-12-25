// Poll: a biunion from an async fn that takes a receiver per side, not one `Inputs` of both.
#![allow(unused)]
// hint: several inputs are one parameter, and so are several outputs
use areamy::poll::{
    self,
    future::{Receiver, Sender},
};
use areamy::{At, DefaultThread, Writes, biunion};

async fn merge(
    _left: Receiver<usize>,
    _right: Receiver<usize>,
    _output: Sender<usize>,
) -> Result<(), areamy::error::Error> {
    Ok(())
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let node = thread.biunion(merge).at(biunion::Left).input();
    let _input = node.at_ref(biunion::Left).writer::<usize>()?;
    Ok(())
}
