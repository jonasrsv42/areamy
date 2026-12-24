// `pushes` from a bifurcation whose side isn't named. The router's type is written out: the
// `at_mut` hint only prints once its thread is known.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::bifurcation::work::node::Node as Router;
use areamy::work::Bifurcation;
use areamy::{DefaultThread, Message, Pushes, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let mut router: Bifurcation<
        '_,
        Router<usize, usize, usize, Trackable<&'static str>, DefaultThread, Split>,
    > = Bifurcation::of(split());
    let receiver = areamy::sync::Receiver::<Message<usize>>::new();
    router.pushes(&receiver)?;
    Ok(())
}
