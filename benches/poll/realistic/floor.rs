//! The harness with no graph in it. A bench close to this one is measuring the harness and not areamy.

use crate::harness::{Bench, Graph, Output};
use areamy::ThreadBundle;
use criterion::Criterion;

fn graph<'p>() -> Graph<'p> {
    let output = Output::new();
    Graph::new(Box::new(output.sender()), ThreadBundle::new(), output)
}

pub fn floor(c: &mut Criterion) {
    let mut group = c.benchmark_group("poll/realistic");
    Bench::new(&mut group, "floor").run(graph);
    group.finish();
}
