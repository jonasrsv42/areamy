//! Pull chains: fused lines without synchronization.

#[cfg(feature = "trace")]
compile_error!("benches time with `trace` off: its logs fire on every full edge");

mod common;

use areamy::pull::{Line, WriterBuffer};
use areamy::{DefaultThread, Message, Pullable, Pushable, Via, Writes};
use common::{Pass, frame};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;

fn three_lines(c: &mut Criterion) {
    let mut group = c.benchmark_group("pull/three_lines");
    group.throughput(Throughput::Elements(1));

    let source = WriterBuffer::<Message<usize>, DefaultThread>::new();
    let mut writer = source.writer().unwrap();
    let mut chain = source
        .via(Line::of(Pass::new()))
        .unwrap()
        .via(Line::of(Pass::new()))
        .unwrap()
        .via(Line::of(Pass::new()))
        .unwrap();
    group.bench_function("payload=usize", |b| {
        b.iter(|| {
            writer.push(Message::Data(black_box(1))).unwrap();
            black_box(chain.pull().unwrap());
        })
    });

    let source = WriterBuffer::<Message<Vec<f32>>, DefaultThread>::new();
    let mut writer = source.writer().unwrap();
    let mut chain = source
        .via(Line::of(Pass::new()))
        .unwrap()
        .via(Line::of(Pass::new()))
        .unwrap()
        .via(Line::of(Pass::new()))
        .unwrap();
    group.bench_function("payload=frame", |b| {
        b.iter_batched(
            frame,
            // Returned, so criterion drops the frame after the clock stops.
            |frame| {
                writer.push(Message::Data(frame)).unwrap();
                chain.pull().unwrap()
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

criterion_group!(benches, three_lines);
criterion_main!(benches);
