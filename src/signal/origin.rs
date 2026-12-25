//! Track the [Origin] and path of signals passing through the graph.
use core::fmt::Debug;

/// [`Origin`] is what makes a signal recognisable. We send a signal in, and when one comes out the
/// other end we compare the two to know if it is ours.
pub trait Origin: Debug + Eq + Sync + Send {}

impl Origin for usize {}

/// Lets us name a signal with a plain string, such as `"end of sentence"`.
impl Origin for &str {}
