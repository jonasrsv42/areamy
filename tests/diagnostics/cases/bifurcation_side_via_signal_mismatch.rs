// A bifurcation side `via` a line that takes another signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::bifurcation::work::node::Node as Router;
use areamy::node::line::work::node::Node;
use areamy::work::{Bifurcation, Line};
use areamy::{At, DefaultThread, Trackable, Via, bifurcation};

fn main() -> Result<(), areamy::error::Error> {
    let router: Bifurcation<
        '_,
        Router<usize, usize, usize, Trackable<&'static str>, DefaultThread, Split>,
    > = Bifurcation::of(split());
    let tail: Line<'_, Node<usize, usize, Trackable<usize>, DefaultThread, Pass>> =
        Line::of(pass());
    let _out = router.at::<bifurcation::Left>().via(tail)?;
    Ok(())
}
