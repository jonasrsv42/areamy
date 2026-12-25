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
//! # New shapes
//!
//! For a node of a new shape to run async fns:
//!
//! - Where it has several inputs, their bundle implements [Receivers] field by field; where it has
//!   several outputs, theirs implements [Senders].
//! - The bundle's other ends, which the node holds, take each input ([TrySend](crate::TrySend)) and
//!   give each output ([Next](crate::Next)) at its [Multiplicity](crate::graph::Multiplicity).
//! - [FutureRoutine] implements the node's routine trait, e.g.
//!   `impl LineRoutine<..> for FutureRoutine<..> where Self: TrySend<..> + Flush + Poll`.
//!
//! ```
//! use areamy::graph::Multiplicity;
//! use areamy::poll::future::{Input, Receiver, Receivers, Sender, Senders, input, output};
//! use areamy::poll::{Context, IntoRoutineFactory, RoutineFactory, Wakers};
//! use areamy::{Accept, Error, Next, TrySend, wake::LocalWaker};
//! use std::num::NonZeroUsize;
//!
//! /// One per input, or per output, of a node with two of each.
//! struct Duo<A, B = A>(A, B);
//!
//! impl<A: Receivers, B: Receivers> Receivers for Duo<A, B> {
//!     type Wakers = Duo<A::Wakers, B::Wakers>;
//!     type Senders = Duo<A::Senders, B::Senders>;
//!
//!     fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
//!         Duo(A::channel(wakers.0, home.clone(), bound), B::channel(wakers.1, home, bound))
//!     }
//!     fn receivers(senders: &Self::Senders) -> Self {
//!         Duo(A::receivers(&senders.0), B::receivers(&senders.1))
//!     }
//!     fn flush(senders: &Self::Senders) -> Result<(), Error> {
//!         A::flush(&senders.0)?;
//!         B::flush(&senders.1)
//!     }
//!     fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
//!         A::renew(&mut senders.0)?;
//!         B::renew(&mut senders.1)
//!     }
//! }
//!
//! impl<A: Senders, B: Senders> Senders for Duo<A, B> {
//!     type Wakers = Duo<A::Wakers, B::Wakers>;
//!     type Receivers = Duo<A::Receivers, B::Receivers>;
//!
//!     fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Receivers {
//!         Duo(A::channel(wakers.0, home.clone(), bound), B::channel(wakers.1, home, bound))
//!     }
//!     fn senders(receivers: &Self::Receivers) -> Self {
//!         Duo(A::senders(&receivers.0), B::senders(&receivers.1))
//!     }
//! }
//!
//! struct First;
//! impl Multiplicity for First {}
//! impl<A, B> TrySend<A, First> for Duo<input::Sender<A>, B> {
//!     fn try_send(&mut self, message: A) -> Result<Accept<A>, Error> {
//!         self.0.try_send(message)
//!     }
//! }
//! impl<A, B> Next<A, First> for Duo<output::Receiver<A>, B> {
//!     fn next(&mut self) -> Result<Option<A>, Error> {
//!         self.0.next()
//!     }
//! }
//! // and so for the second
//!
//! async fn relay(
//!     input: Duo<Receiver<u8>, Receiver<char>>,
//!     output: Duo<Sender<u8>, Sender<char>>,
//! ) -> Result<(), Error> {
//!     while let (Input::Data(a), Input::Data(b)) = (input.0.recv().await?, input.1.recv().await?) {
//!         output.0.send(a).await?;
//!         output.1.send(b).await?;
//!     }
//!     Ok(())
//! }
//!
//! type DuoWakers = Wakers<Duo<LocalWaker>, Duo<LocalWaker>>;
//! fn node<'params, Marker>(
//!     routine: impl IntoRoutineFactory<
//!         'params,
//!         DuoWakers,
//!         Marker,
//!         Factory: RoutineFactory<'params, DuoWakers, Routine: TrySend<u8, First> + Next<u8, First>>,
//!     >,
//! ) {
//! }
//! node(relay);
//! ```

mod deadline;
pub mod input;
pub mod output;
mod waiters;

pub use crate::node::poll::future::{Factory, FutureRoutine, Receivers, Segments, Senders, once};
pub use input::{Input, Receiver};
pub use output::Sender;
