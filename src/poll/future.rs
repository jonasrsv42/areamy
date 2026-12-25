//! Async fns as poll routines: a [FutureRoutine] runs one from a node's input to its output.
//!
//! The async fn takes the [Receiver] of the node's input and the [Sender] of its output. Where the
//! node has several inputs, their receivers are one parameter, the node's bundle of them, and so are
//! the senders of several outputs:
//!
//! ```
//! use areamy::Error;
//! use areamy::biunion::Inputs;
//! use areamy::poll::future::{Input, Receiver, Sender};
//! use areamy::poll::try_join;
//!
//! async fn triple(input: Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
//!     while let Input::Data(value) = input.recv().await? {
//!         output.send(value * 3).await?;
//!     }
//!     Ok(())
//! }
//!
//! async fn merge(
//!     Inputs { left, right }: Inputs<Receiver<usize>>,
//!     output: Sender<usize>,
//! ) -> Result<(), Error> {
//!     try_join(triple(left, output.clone()), triple(right, output)).await?;
//!     Ok(())
//! }
//!
//! # use areamy::{At, DefaultThread, Writes, poll, biunion::{Left, Right}};
//! # fn main() -> Result<(), Error> {
//! # let mut thread = poll::Thread::<DefaultThread>::new();
//! let line = thread.line(triple);
//! let merge = thread.biunion(merge);
//! # let _writer = line.input().writer::<usize>()?;
//! # let _writer = merge.at(Left).input().at(Right).input().at_ref(Left).writer::<usize>()?;
//! # Ok(())
//! # }
//! ```
//!
//! A closure is passed the same way with its parameters' types written,
//! `|input: Receiver<_>, output: Sender<_>| async move { .. }`. The async fn runs once per segment,
//! so a closure can't move a capture into its future: [once::factory] runs one segment, from an
//! [FnOnce]. For concurrent sub-tasks, use
//! [try_join](fn@super::try_join) or [race](fn@super::race).
//!
//! A node of a new shape runs async fns once its bundles implement [Receivers] and [Senders].

mod deadline;
pub mod input;
pub mod output;
mod waiters;

pub use crate::node::poll::future::{Factory, FutureRoutine, Receivers, Segments, Senders, once};
pub use input::{Input, Receiver};
pub use output::Sender;
