//! Graphs that should not compile, and [Wiring], one that should.

/// This one compiles, and the ones below each break it in their own way.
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

/// `via` moves the upstream, so it can't get two owners. That also means that owners can't form a
/// cycle.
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

/// `at` moves the whole node, so after `at().via` we can't connect its other output anymore.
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

/// If the upstream has two outputs we have to pick one. We don't guess it from the data type.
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

/// If the downstream has two inputs we have to pick one, even when their types differ.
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

/// `at` moves the node and `pushes` doesn't give it back, so it would be dropped.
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

/// `at_ref` can only get from a node, so we can't push from it.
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

/// `at_ref` can only get from a node, so we can't add a tee to it.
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

/// The upstream has to output what the downstream takes in.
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

/// `via` gives back the downstream, which owns the upstream. If we drop it we drop both.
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

/// A reader owns the node it drives, so if we drop it we drop the node.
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

/// A thread owns its nodes, so if we drop it before starting we drop them too.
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

/// The rest of what is lost if we drop it. Each line expects its warning, so this one compiles, but
/// only while all of them warn.
///
/// ```no_run
/// #![deny(unfulfilled_lint_expectations)]
/// # use areamy::poll::{self, Deferred};
/// # use areamy::{Accept, DefaultThread, Pullable, Spawn, TryPush, graph::Select, work};
/// fn returned<T>() -> T {
///     unimplemented!()
/// }
/// # fn main() {}
/// # fn dropped<
/// #     'p,
/// #     L: work::line::Types,
/// #     U: work::biunion::Types,
/// #     F: work::bifurcation::Types,
/// #     PL: poll::line::Types<'p>,
/// #     PU: poll::biunion::Types<'p>,
/// #     P: Pullable,
/// # >() {
/// #[expect(unused_must_use)]
/// returned::<work::Line<'_, L>>();
/// #[expect(unused_must_use)]
/// returned::<work::Biunion<'_, U>>();
/// #[expect(unused_must_use)]
/// returned::<work::Bifurcation<'_, F>>();
/// #[expect(unused_must_use)]
/// returned::<work::Pulled<'_, P>>();
/// #[expect(unused_must_use)]
/// returned::<poll::Line<'p, Deferred, Deferred, PL>>();
/// #[expect(unused_must_use)]
/// returned::<poll::Biunion<'p, Deferred, Deferred, Deferred, PU>>();
/// #[expect(unused_must_use)]
/// returned::<poll::LineBuilder<'_, '_, DefaultThread>>();
/// #[expect(unused_must_use)]
/// returned::<poll::BiunionBuilder<'_, '_, DefaultThread>>();
/// #[expect(unused_must_use)]
/// returned::<Select<(), ()>>();
/// #[expect(unused_must_use)]
/// returned::<Spawn<()>>();
/// #[expect(unused_must_use)]
/// returned::<Accept<()>>();
/// #[expect(unused_must_use)]
/// returned::<TryPush<()>>();
/// # }
/// ```
pub struct DroppedRest;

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

/// An edge has only one reader, so we can't clone the receiver.
///
/// ```compile_fail,E0277
/// fn require_clone<T: Clone>() {}
/// require_clone::<areamy::edge::sync::Receiver<areamy::Message<usize>>>();
/// ```
pub struct CloneSyncReceiver;

/// An edge has only one reader, so two threads can't share the receiver.
///
/// ```compile_fail,E0277
/// fn require_sync<T: Sync>() {}
/// require_sync::<areamy::edge::sync::Receiver<areamy::Message<usize>>>();
/// ```
pub struct ShareSyncReceiver;

/// An edge has only one reader, so we can't clone the receiver.
///
/// ```compile_fail,E0277
/// fn require_clone<T: Clone>() {}
/// require_clone::<areamy::edge::waking::Receiver<areamy::Message<usize>>>();
/// ```
pub struct CloneWakingReceiver;

/// An edge has only one reader, so two threads can't share the receiver.
///
/// ```compile_fail,E0277
/// fn require_sync<T: Sync>() {}
/// require_sync::<areamy::edge::waking::Receiver<areamy::Message<usize>>>();
/// ```
pub struct ShareWakingReceiver;

/// `resume` may block, so it only works for edges that can.
///
/// ```compile_fail,E0599
/// use areamy::edge::fanout::Fanout;
/// type Signal = areamy::Trackable<&'static str>;
/// type Edge = Box<dyn areamy::poll::Sink<Message = areamy::Message<usize, Signal>>>;
/// fn resume(fanout: &mut Fanout<Edge>) {
///     let _ = fanout.resume("node");
/// }
/// ```
pub struct ResumePollEdge;
