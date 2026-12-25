//! Graphs that should not compile, and [Wiring], one that should.

/// The passing wiring the cases below break.
///
/// ```
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Biunion, Line};
/// # use areamy::{At, Pushes, Reads, Schedules, Tees, Via, Writes, bifurcation, biunion};
/// # fn main() -> Result<(), areamy::error::Error> {
/// let head = Line::of(pass());
/// let _input = head.writer()?;
/// let mut router = head.via(Bifurcation::of(split()))?;
/// let noise = Line::of(pass());
/// router.at_mut(bifurcation::Right).pushes(&noise)?;
/// let mut _side = router.at_mut(bifurcation::Right).tee()?;
/// let speech = router.at(bifurcation::Left).via(Line::of(pass()))?;
///
/// let merge = Biunion::of(join());
/// let _text = merge.at_ref(biunion::Right).writer::<String>()?;
/// let mut merge = speech.via(merge.at(biunion::Left))?;
/// merge.at_mut(biunion::Left).schedules(noise)?;
/// let _out = merge.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct Wiring;

/// An upstream is moved by `via`: owning it twice (a cycle's first step) is a use after move.
///
/// ```compile_fail,E0382
/// # include!("misuse/routines.rs");
/// # use areamy::work::Line;
/// # use areamy::{Reads, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// let head = Line::of(pass());
/// let _input = head.writer()?;
/// let _first = head.via(Line::of(pass()))?.reader()?;
/// let _second = head.via(Line::of(pass()))?.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct OwnedTwice;

/// A moved side is owned too: the router can't be wired again after `at().via`.
///
/// ```compile_fail,E0382
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Line};
/// # use areamy::{At, Reads, Tees, Via, Writes, bifurcation};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let mut router = head.via(Bifurcation::of(split()))?;
/// let _speech = router.at(bifurcation::Left).via(Line::of(pass()))?.reader()?;
/// let _noise = router.at_mut(bifurcation::Right).tee::<usize>()?;
/// # Ok(())
/// # }
/// ```
pub struct SideOwnedTwice;

/// A two-sided upstream needs its side named; no guessing by data type.
///
/// ```compile_fail,E0599
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Line};
/// # use areamy::{Reads, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let router = head.via(Bifurcation::of(split()))?;
/// let _speech = router.via(Line::of(pass()))?.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct UpstreamSideMissing;

/// A two-sided downstream needs its side named, even when the input types differ.
///
/// ```compile_fail,E0277
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Biunion, Line};
/// # use areamy::{Reads, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let _merge = head.via(Biunion::of(join()))?.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct DownstreamSideMissing;

/// `at` moves: pushing from a moved side would drop the node.
///
/// ```compile_fail,E0599
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Line};
/// # use areamy::{At, Pushes, Via, Writes, bifurcation};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let router = head.via(Bifurcation::of(split()))?;
/// router.at(bifurcation::Right).pushes(&Line::of(pass()))?;
/// # Ok(())
/// # }
/// ```
pub struct PushFromMovedSide;

/// `at_ref` only gets from a node: it can't be pushed from.
///
/// ```compile_fail,E0599
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Line};
/// # use areamy::{At, Pushes, Via, Writes, bifurcation};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let router = head.via(Bifurcation::of(split()))?;
/// router.at_ref(bifurcation::Right).pushes(&Line::of(pass()))?;
/// # Ok(())
/// # }
/// ```
pub struct PushFromSharedSide;

/// `at_ref` only gets from a node: it can't take a tee.
///
/// ```compile_fail,E0599
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Bifurcation, Line};
/// # use areamy::{At, Tees, Via, Writes, bifurcation};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let router = head.via(Bifurcation::of(split()))?;
/// let _side = router.at_ref(bifurcation::Right).tee::<usize>()?;
/// # Ok(())
/// # }
/// ```
pub struct TeeOnSharedSide;

/// The data types of an owning edge must match.
///
/// ```compile_fail,E0271
/// # include!("misuse/routines.rs");
/// # use areamy::work::Line;
/// # use areamy::{Reads, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head = Line::of(pass());
/// # let _input = head.writer()?;
/// let _words = head.via(Line::of(text()))?.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct DataMismatch;

/// A poll node can't own a work node, since they are scheduled differently. Open the `.input()` of
/// the poll node and push into that instead.
///
/// ```compile_fail,E0277
/// # include!("misuse/routines.rs");
/// # use areamy::poll;
/// # use areamy::work::Line;
/// # use areamy::{DefaultThread, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// let mut thread = poll::Thread::<DefaultThread>::new();
/// let head = Line::of(pass());
/// let _input = head.writer()?;
/// let _node = head.via(thread.line(forward))?;
/// # Ok(())
/// # }
/// ```
pub struct WorkIntoPoll;

/// A work node can't own a poll node, since they are scheduled differently. Open the `.output()` of
/// the poll node and push from that instead.
///
/// ```compile_fail,E0277
/// # include!("misuse/routines.rs");
/// # use areamy::poll;
/// # use areamy::work::Line;
/// # use areamy::{DefaultThread, Reads, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// let mut thread = poll::Thread::<DefaultThread>::new();
/// let head = thread.line(forward).input();
/// let _input = head.writer()?;
/// let _out = head.via(Line::of(pass()))?.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct PollIntoWork;

/// `via` hands back the downstream; dropping it drops the subgraph.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// # include!("misuse/routines.rs");
/// # use areamy::work::{Line, LineConstraint};
/// # use areamy::{DefaultThread, Trackable, Via, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let head: Line<'_, LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
/// #     Line::of(pass());
/// # let _input = head.writer()?;
/// head.via(Line::of(pass()))?;
/// # Ok(())
/// # }
/// ```
pub struct DroppedDownstream;

/// A reader owns the node it drives; dropping it drops the subgraph.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// # include!("misuse/routines.rs");
/// # use areamy::work::Line;
/// # use areamy::{Reads, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let tail = Line::of(pass());
/// # let _input = tail.writer()?;
/// tail.reader()?;
/// # Ok(())
/// # }
/// ```
pub struct DroppedReader;

/// A thread stream owns its root; dropping it unstarted drops the subgraph.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// # include!("misuse/routines.rs");
/// # use areamy::work::Line;
/// # use areamy::{DefaultThread, Streams, Writes};
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let root = Line::of(pass());
/// # let _input = root.writer()?;
/// root.stream::<DefaultThread>();
/// # Ok(())
/// # }
/// ```
pub struct DroppedStream;

/// We can only [Get](crate::graph::Get) a connection as a `dyn Trait`, a concrete type is not
/// something we can box as.
///
/// ```compile_fail,E0277
/// use areamy::graph::Get;
/// use areamy::sync::{Receiver, Sender};
/// let receiver = Receiver::<areamy::Message<usize>>::new();
/// let _ = Get::<Sender<areamy::Message<usize>>>::get(&receiver);
/// ```
pub struct GetConcrete;
