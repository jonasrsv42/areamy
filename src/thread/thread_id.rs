//! [std::thread::Thread] markers.
use core::fmt::Debug;

/// [`ThreadId`] is a type that stands for a group of threads. We mark a graph node with it to say
/// which threads are allowed to schedule the node.
pub trait ThreadId: Send + Sync + 'static {
    /// The name we give the OS thread, and what we call it when we print an error.
    ///
    /// Per default it is the name of the type without path or generics, since Linux only keeps 15
    /// bytes. That way `Per<Camera>` and `Per<Mic>` are both called `Per`, but you can override
    /// this to tell them apart.
    fn name() -> &'static str {
        let path = core::any::type_name::<Self>();
        let without_generics = path.split('<').next().unwrap_or(path);
        without_generics
            .rsplit("::")
            .next()
            .unwrap_or(without_generics)
    }
}

/// [`DefaultThread`] is the [ThreadId] to use when there is no need to tell threads apart.
#[derive(Debug)]
pub struct DefaultThread {}

impl ThreadId for DefaultThread {}

/// Declares [ThreadId] types, as in `thread_id!(pub EncoderThread, DecoderThread);`
#[macro_export]
macro_rules! thread_id {
    ($($vis:vis $name:ident),+ $(,)?) => {
        $(
            #[derive(Debug, Clone)]
            $vis struct $name;
            impl $crate::ThreadId for $name {}
        )+
    };
}
