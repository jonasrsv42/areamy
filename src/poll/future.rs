//! Async fns as poll routines: a [FutureRoutine] runs one from a node's input to its output.
//!
//! The async fn takes the [Receiver] of the node's input and the [Sender] of its output. Several
//! inputs are one parameter, the node's bundle of their receivers, and so are several outputs, e.g.
//! `async fn(Inputs<Receiver<L>, Receiver<R>>, Sender<Out>)` for a biunion. See `double` in
//! `tests/example.rs`, and `apply_config` in `src/tests/poll/biunion.rs`.
//!
//! A closure is passed the same way with its parameters' types written,
//! `|input: Receiver<_>, output: Sender<_>| async move { .. }`; one that moves a capture into its
//! future goes through [once::factory]. For concurrent sub-tasks, use
//! [try_join](fn@super::try_join) or [race](fn@super::race). To run async fns on a node of your own,
//! see [new shapes](Receivers#new-shapes).

mod deadline;
pub mod input;
pub mod output;
mod waiters;

pub use crate::node::poll::future::{Factory, FutureRoutine, Futures, Receivers, Senders, once};
pub use input::{Input, Receiver};
pub use output::Sender;
