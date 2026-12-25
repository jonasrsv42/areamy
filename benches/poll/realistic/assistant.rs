//! A voice assistant on a device: frames stream in, the brain replies in bursts and a speaker plays
//! them.
//!
//! ```text
//! mic → into → skip → brain → smoother → flat_map → tick → speaker edge
//!       └────────────── one poll thread ──────────────┘
//! ```
//!
//! - `unpaced`: everything runs as fast as it can. With a bounded speaker edge this is noisy, since
//!   the edge swings between empty and full.
//! - `slow_speaker`: the output edge stays full, so we measure parking and waking. The wall time is
//!   the speaker's, hence we look at the CPU of the graph's thread.
//! - `paced`: the mic sends one frame at a time, as if it was live. Also measures CPU.

use crate::harness::{self, Bench, Graph, Metric};
use crate::support::{AudioFrame, SyncHop};
use areamy::error::Error;
use areamy::graph::Get;
use areamy::poll::future::{Input, input, output};
use areamy::sync::Receiver;
use areamy::{Message, Pushes, ThreadBundle, ThreadId, Via, poll};
use criterion::Criterion;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

areamy::thread_id!(GraphThread);

/// Frames in one request to the brain, and in its reply.
const BRAIN_BURST: usize = harness::BATCH;
/// Frames the smoother collects before releasing them.
const CHUNK: usize = 5;
/// Frames the speaker's output edge holds.
const SPEAKER_BOUND: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// Far slower than the graph, so that the output edge stays full.
const SLOW_SPEAKER: Duration = Duration::from_micros(6);
/// The paced mic's period: compressed from 20 ms so a sample takes seconds, still slow enough
/// that the graph drains each frame before the next.
const MIC_PERIOD: Duration = Duration::from_micros(50);
/// The network's answer time. Zero, since we don't want to measure it.
const NETWORK: Duration = Duration::ZERO;
/// How long the smoother waits before it releases a partial chunk. Long enough that preemption
/// doesn't trip it.
const STREAMING_TIMEOUT: Duration = Duration::from_millis(100);

const _: () = assert!(
    harness::BATCH.is_multiple_of(BRAIN_BURST) && harness::BATCH.is_multiple_of(CHUNK),
    "a batch must drain"
);

/// Partial chunks the smoother released on a timeout. Frames arrive in whole chunks, so any is a
/// stall inside the measurement.
static PARTIALS: AtomicUsize = AtomicUsize::new(0);

/// Collects `BRAIN_BURST` frames as one request, waits for the network, then replies with a burst.
async fn brain(
    input: input::Receiver<AudioFrame>,
    output: output::Sender<AudioFrame>,
) -> Result<(), Error> {
    let mut request = Vec::with_capacity(BRAIN_BURST);
    loop {
        while request.len() < BRAIN_BURST {
            match input.recv().await? {
                Input::Data(frame) => request.push(frame),
                Input::Flush => return reply(&output, &mut request).await,
            }
        }
        poll::sleep(NETWORK).await?;
        reply(&output, &mut request).await?;
    }
}

/// Collects frames into chunks of `CHUNK`; a quiet stream releases what it holds.
async fn smoother(
    input: input::Receiver<AudioFrame>,
    output: output::Sender<AudioFrame>,
) -> Result<(), Error> {
    let mut chunk = Vec::with_capacity(CHUNK);
    loop {
        match input.recv_with_timeout(STREAMING_TIMEOUT).await? {
            Some(Input::Data(frame)) => {
                chunk.push(frame);
                if chunk.len() == CHUNK {
                    reply(&output, &mut chunk).await?;
                }
            }
            Some(Input::Flush) => return reply(&output, &mut chunk).await,
            None => {
                if !chunk.is_empty() {
                    PARTIALS.fetch_add(1, Ordering::Relaxed);
                }
                reply(&output, &mut chunk).await?;
            }
        }
    }
}

/// Send everything held, in order.
async fn reply(
    output: &output::Sender<AudioFrame>,
    held: &mut Vec<AudioFrame>,
) -> Result<(), Error> {
    for frame in held.drain(..) {
        output.send(frame).await?;
    }
    Ok(())
}

fn graph<'p>(bound: Option<NonZeroUsize>) -> Graph<'p> {
    let mut graph = poll::Thread::<GraphThread>::new();
    let into = graph.line(SyncHop::new).input();
    let mic: harness::Input = Get::get(&into).unwrap();
    let mut tick = into
        .via(graph.line(SyncHop::new))
        .unwrap()
        .via(graph.line(brain))
        .unwrap()
        .via(graph.line(smoother))
        .unwrap()
        .via(graph.line(SyncHop::new))
        .unwrap()
        .via(graph.line(SyncHop::new))
        .unwrap()
        .output();
    let speaker = match bound {
        Some(bound) => Receiver::<Message<AudioFrame>>::bounded(bound),
        None => Receiver::new(),
    };
    tick.pushes(&speaker).unwrap();
    graph.add(tick);

    let mut threads = ThreadBundle::new();
    threads.add(graph);
    Graph::new(mic, threads, speaker).check(no_partials)
}

fn no_partials() {
    let partials = PARTIALS.swap(0, Ordering::Relaxed);
    assert_eq!(partials, 0, "the smoother timed out mid-chunk");
}

pub fn assistant(c: &mut Criterion) {
    let mut group = c.benchmark_group("poll/realistic/assistant");
    let bounded = Some(SPEAKER_BOUND);

    // Wall time only: its CPU varies with the swings as much as its wall time does.
    Bench::new(&mut group, &format!("unpaced/bound={SPEAKER_BOUND}")).run(|| graph(bounded));
    Bench::new(&mut group, "unpaced/bound=none").run(|| graph(None));
    let cost = SLOW_SPEAKER.as_micros();
    Bench::new(
        &mut group,
        &format!("slow_speaker/cost={cost}us/bound={SPEAKER_BOUND}"),
    )
    .output_cost(SLOW_SPEAKER)
    .metric(Metric::Cpu(GraphThread::name()))
    .run(|| graph(bounded));
    // Steady input, so a change that only helps bursts shows as none here.
    let period = MIC_PERIOD.as_micros();
    Bench::new(&mut group, &format!("paced/period={period}us/bound=none"))
        .pace(MIC_PERIOD)
        .metric(Metric::Cpu(GraphThread::name()))
        .run(|| graph(None));
    group.finish();
}
