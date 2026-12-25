//! The threads that run our graphs, and how they ended once we join them.
//!
//! Starting a thread consumes it and returns a handle, and joining consumes the handle. That
//! way it doesn't compile to start a thread twice, or to join one we never started.
//!
//! ```
//! # use areamy::{DefaultThread, ThreadBundle, ThreadStream, poll};
//! # let encoder = poll::Thread::<DefaultThread>::new();
//! # let decoder = ThreadStream::<DefaultThread>::new();
//! let mut bundle = ThreadBundle::new();
//! bundle.add(encoder).add(decoder);
//! std::thread::scope(|s| {
//!     let handle = bundle.start(s);
//!     handle.join()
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
