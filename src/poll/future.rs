//! Async fns as poll routines: a [FutureRoutine] runs one from a node's input to its output.
//!
//! The async fn takes the [Receiver] of the node's input and the [Sender] of its output. Several
//! inputs are one parameter, the node's bundle of their receivers, and so are several outputs:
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
