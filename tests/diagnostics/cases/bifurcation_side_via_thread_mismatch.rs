// A bifurcation side `via` a line that lives on another thread.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::bifurcation::work::node::Node as Router;
use areamy::node::line::work::node::Node;
use areamy::work::{Bifurcation, Line};
use areamy::{At, DefaultThread, Trackable, Via, bifurcation};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let router: Bifurcation<
        '_,
        Router<usize, usize, usize, Trackable<&'static str>, DefaultThread, Split>,
    > = Bifurcation::of(split());
    let tail: Line<'_, Node<usize, usize, Trackable<&'static str>, Other, Pass>> =
        Line::of(pass());
    let _out = router.at::<bifurcation::Left>().via(tail)?;
    Ok(())
}
