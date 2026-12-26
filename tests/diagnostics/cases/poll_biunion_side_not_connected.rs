// Poll: two biunions added to their thread, each with one side that has no input.
#![allow(unused)]
// hint: input is not connected
use areamy::biunion::{Inputs, Left, Right};
use areamy::poll::{
    self,
    future::{Receiver, Sender},
};
use areamy::{At, DefaultThread, Trackable};

async fn merge(
    _inputs: Inputs<Receiver<usize>>,
    _output: Sender<usize>,
) -> Result<(), areamy::error::Error> {
    Ok(())
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    type Signal = Trackable<&'static str>;
    let no_left = thread
        .biunion::<_, _, _, Signal, _, _, _>(merge)
        .at(Right)
        .input();
    let no_right = thread
        .biunion::<_, _, _, Signal, _, _, _>(merge)
        .at(Left)
        .input();
    thread.add(no_left);
    thread.add(no_right);
    Ok(())
}
