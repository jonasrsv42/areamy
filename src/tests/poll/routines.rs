//! What a [FutureRoutine]'s factory takes: a plain or generic `async fn`, or an `async move`
//! closure. Each runs segment by segment through the routine traits, created by its factory as a
//! node would, so its types are inferred from the same bounds.

use crate::biunion;
use crate::biunion::Inputs;
use crate::error::Error;
use crate::node::biunion::poll::routine::tests::noop_biunion_wakers;
use crate::node::line::poll::routine::tests::noop_line_wakers;
use crate::node::routine::{Accept, Flush, Next, Poll, TrySend};
use crate::poll::context::mock::noop_context;
use crate::poll::future::{FutureRoutine, once};
use crate::poll::future::{Input, Receiver, Sender};
use crate::poll::{BiunionRoutine, LineRoutine, RoutineFactory, Wakers, try_join};
use crate::wake::LocalWaker;

/// Polls per segment before it counts as hung.
const POLLS: usize = 100;

async fn triple(input: Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
    while let Input::Data(value) = input.recv().await? {
        output.send(value * 3).await?;
    }
    Ok(())
}

/// `T` comes from the routine's use.
async fn relay<T>(input: Receiver<T>, output: Sender<T>) -> Result<(), Error> {
    forward(&input, &output).await
}

async fn forward<T>(input: &Receiver<T>, output: &Sender<T>) -> Result<(), Error> {
    while let Input::Data(value) = input.recv().await? {
        output.send(value).await?;
    }
    Ok(())
}

async fn merge<T>(
    Inputs { left, right }: Inputs<Receiver<T>>,
    output: Sender<T>,
) -> Result<(), Error> {
    try_join(forward(&left, &output), forward(&right, &output)).await?;
    Ok(())
}

/// One segment, as the node runs it: sends `data` as the queue takes it (via `send`), then the
/// Flush (via `flush`), polling and draining the output until the segment ends.
fn segment<R: Poll + Next<usize>>(
    routine: &mut R,
    data: &[usize],
    mut send: impl FnMut(&mut R, usize) -> Accept<usize>,
    flush: impl FnOnce(&mut R),
) -> Vec<usize> {
    let mut cx = noop_context();
    let mut data = data.iter().copied().peekable();
    let mut flush = Some(flush);
    let mut out = Vec::new();
    for _ in 0..POLLS {
        while let Some(&value) = data.peek() {
            match send(routine, value) {
                Accept::Accepted => _ = data.next(),
                Accept::Full(_) => break,
            }
        }
        if data.peek().is_none()
            && let Some(flush) = flush.take()
        {
            flush(routine);
        }
        let ready = routine.poll(&mut cx).unwrap().is_ready();
        while let Some(value) = routine.next().unwrap() {
            out.push(value);
        }
        if ready {
            return out;
        }
    }
    panic!("segment never ended");
}

/// Runs `segments` through the line routine `factory` creates; the output per segment.
fn run_line<'params, F>(factory: F, segments: &[&[usize]]) -> Vec<Vec<usize>>
where
    F: RoutineFactory<'params, Wakers>,
    F::Routine: LineRoutine<usize, usize>,
{
    let mut routine = factory.create(noop_line_wakers());
    segments
        .iter()
        .map(|data| {
            segment(
                &mut routine,
                data,
                |routine, value| routine.try_send(value).unwrap(),
                |routine| routine.flush().unwrap(),
            )
        })
        .collect()
}

/// Runs `segments` through the biunion routine `factory` creates, alternating data between left
/// and right; the output per segment, sorted as the sides interleave.
fn run_biunion<'params, F>(factory: F, segments: &[&[usize]]) -> Vec<Vec<usize>>
where
    F: RoutineFactory<'params, Wakers<Inputs<LocalWaker>>>,
    F::Routine: BiunionRoutine<usize, usize, usize>,
{
    let mut routine = factory.create(noop_biunion_wakers());
    segments
        .iter()
        .map(|data| {
            let mut left = true;
            let mut out = segment(
                &mut routine,
                data,
                |routine, value| {
                    let accept = if left {
                        TrySend::<usize, biunion::Left>::try_send(routine, value)
                    } else {
                        TrySend::<usize, biunion::Right>::try_send(routine, value)
                    };
                    left = !left;
                    accept.unwrap()
                },
                |routine| routine.flush().unwrap(),
            );
            out.sort_unstable();
            out
        })
        .collect()
}

#[test]
fn an_async_fn_is_a_routine() {
    let out = run_line(FutureRoutine::factory(triple), &[&[1, 2], &[3]]);
    assert_eq!(out, [vec![3, 6], vec![9]]);
}

#[test]
fn a_generic_async_fn_infers_its_type_from_the_routine() {
    let out = run_line(FutureRoutine::factory(relay), &[&[4], &[5, 6]]);
    assert_eq!(out, [vec![4], vec![5, 6]]);
}

#[test]
fn a_closure_may_borrow_from_the_scope() {
    let scale = 7;
    let scale = &scale;
    let out = run_line(
        FutureRoutine::factory(
            move |input: Receiver<usize>, output: Sender<usize>| async move {
                while let Input::Data(value) = input.recv().await? {
                    output.send(value * *scale).await?;
                }
                Ok(())
            },
        ),
        &[&[2]],
    );
    assert_eq!(out, [vec![14]]);
}

#[test]
fn biunion_takes_a_generic_async_fn() {
    let out = run_biunion(FutureRoutine::factory(merge), &[&[1, 2], &[3]]);
    assert_eq!(out, [vec![1, 2], vec![3]]);
}

#[test]
fn once_takes_a_biunions_closure_that_moves_its_captures() {
    struct NotClone(usize);
    let bias = NotClone(5);
    let out = run_biunion(
        once::factory(
            move |Inputs { left, right }: Inputs<Receiver<usize>>, output: Sender<usize>| async move {
                let bias = bias;
                while let Input::Data(value) = left.recv().await? {
                    output.send(value + bias.0).await?;
                }
                forward(&right, &output).await
            },
        ),
        &[&[1, 2]],
    );
    assert_eq!(out, [vec![2, 6]]);
}
