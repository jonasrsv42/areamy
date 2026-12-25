//! Thread lifecycle management with compile-time state guarantees.
//!
//! Shared runtime glue. The runtimes themselves live in their paradigm:
//! [`crate::work::ThreadStream`] (work) and [`crate::poll::Thread`] (poll).
//! - [`ThreadBundle`] / [`ThreadBundleHandle`]: collections of threads of either kind
//! - [`ThreadId`]: a thread's identity, as a type
//! - [`Threaded`]: a node colored by its [`ThreadId`]
//!
//! State transitions are enforced at compile time — you cannot start a
//! running thread or join an idle thread.
//!
//! # Example
//!
//! ```ignore
//! thread_id!(MyThread);
//!
//! let thread = root.stream::<MyThread>();
//! std::thread::scope(|s| {
//!     let handle = thread.start(s);   // ThreadStream -> ThreadStreamHandle
//!     // Thread is now running...
//!     match handle.join() {
//!         Join::Ok => { /* clean exit */ }
//!         Join::Error(e) => { /* work loop error */ }
//!         Join::Panic(e) => { /* OS thread panicked */ }
//!     }
//! });
//! ```

mod bundle;
pub(crate) mod callback;
pub(crate) mod done;
#[cfg(test)]
pub(crate) mod fixtures;
pub(crate) mod isolate;
pub(crate) mod join;
mod spawn;
mod thread_id;
mod threaded;
pub(crate) mod type_erase;

pub use bundle::{ThreadBundle, ThreadBundleHandle};
pub use done::{Done, Failure};
pub use join::{BundleJoin, Join};
pub(crate) use spawn::Options as SpawnOptions;
pub use spawn::{NeverStarted, Spawn};
pub use thread_id::{DefaultThread, ThreadId};
pub use threaded::Threaded;
