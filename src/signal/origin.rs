//! [Origin]: what tells one signal from another.
use core::fmt::Debug;

/// The identity of a signal passed into the graph, such as a `&str` name. Compared with [Eq], it
/// tells whoever waits for a signal that this is the one, e.g. [LineIo::flush](crate::LineIo::flush).
///
/// It doesn't stop a signal that travels in a circle:
/// [FollowData](crate::edge::policy::FollowData) does, whatever the origin.
pub trait Origin: Debug + Eq + Sync + Send {}

impl Origin for usize {}

/// Default signal is usually a [crate::signal::Trackable<&static str>]
impl Origin for &str {}
