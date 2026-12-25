//! Write a poll routine as an async fn. It reads from a [Receiver] and writes to a [Sender], and
//! what it has to remember between two messages is just its local variables.
//!
//! ```
//! # use areamy::{error::Error, poll::future::{Input, Receiver, Sender}};
//! async fn double(input: Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
//!     while let Input::Data(value) = input.recv().await? {
//!         output.send(value * 2).await?;
//!     }
//!     Ok(())
//! }
//! ```
//!
//! It returns once it has read [Input::Flush], and is called anew for what comes after. For a
//! closure that can only be called once see [once].
//!
//! A closure has to write out the types of its parameters, as in
//! `|input: Receiver<_>, output: Sender<_>|`. If the node has several inputs they come as one
//! parameter, see [Receivers].
//!
//! To wait on two things at the same time use [race](fn@super::race) or
//! [try_join](fn@super::try_join).

mod deadline;
pub mod input;
pub mod output;
mod waiters;

pub use crate::node::poll::future::{Factory, FutureRoutine, Futures, Receivers, Senders, once};
pub use input::{Input, Receiver};
pub use output::Sender;
