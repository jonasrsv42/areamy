use crate::thread::done::Failure;
use crate::thread::isolate::isolate;
use crate::thread::type_erase::BundledThread;
use alloc::sync::Arc;
use std::sync::Mutex;

pub(super) type OnFirstError<'params> = Box<dyn FnOnce(&Failure) + Send + 'params>;

/// Shares one list of callbacks between all threads. The first to fail takes the whole list and
/// the rest find it empty, so each callback runs at most once.
///
/// Each callback runs in its own [`isolate`], since one that panics shouldn't cost the others
/// their turn.
pub(super) fn inject<'params>(
    threads: &mut [Box<dyn BundledThread<'params> + 'params>],
    callbacks: Vec<OnFirstError<'params>>,
) {
    if callbacks.is_empty() {
        return;
    }
    let slot: Arc<Mutex<Vec<OnFirstError<'params>>>> = Arc::new(Mutex::new(callbacks));

    for thread in threads.iter_mut() {
        let slot = slot.clone();
        thread.on_done(Box::new(move |done| {
            // Check if a failure before grabbing lock to avoid unnecessary locking.
            let Some(failure) = Failure::from_done(done) else {
                return;
            };
            // Grab lock and take all callbacks for the first failure, subsequent failures will
            // have empty vec with no callbacks.
            let callbacks = match slot.lock() {
                Ok(mut guard) => core::mem::take(&mut *guard),
                Err(_) => {
                    #[cfg(not(feature = "silent"))]
                    eprintln!("on_first_error: mutex poisoned, skipping callbacks");
                    return;
                }
            };
            for cb in callbacks {
                if isolate(|| cb(&failure)) {
                    #[cfg(not(feature = "silent"))]
                    isolate(|| eprintln!("on_first_error callback panicked, continuing"));
                }
            }
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::super::ThreadBundle;
    use crate::error::Error;
    use crate::tests::support::DEADLINE;
    use crate::thread::Failure;
    use crate::thread::fixtures::{Bomb, ThreadA, ThreadB, closes, defused, fails, node, panics};
    use crate::work::Streams;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::panic::panic_any;
    use std::sync::{Mutex, mpsc};

    #[test]
    fn does_not_fire_on_clean_exit() {
        let count = AtomicUsize::new(0);
        let mut bundle = ThreadBundle::new();
        bundle
            .add(node::<ThreadA>(closes).stream())
            .add(node::<ThreadB>(closes).stream())
            .on_first_error(|_| {
                count.fetch_add(1, Ordering::SeqCst);
            });

        std::thread::scope(|s| {
            let _ = bundle.start(s).join();
        });
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    /// The second thread fails in the other way, and only once every callback has run. Each of them
    /// hears of the first failure only, in order, also when the one before it panics or the thread was
    /// added later.
    #[test]
    fn every_callback_hears_the_first_failure_once() {
        type Turn = fn() -> Result<(), Error>;
        let cases: [(Turn, Turn, &str); 2] = [
            (fails, panics, "Fatal\n\nwork failed"),
            (panics, fails, "panic"),
        ];
        for (first, second, failure) in cases {
            let (called, all_called) = mpsc::channel::<()>();
            let heard = Mutex::new(Vec::new());
            let hear = |name: &'static str| {
                let heard = &heard;
                move |failure: &Failure| {
                    let failure = match failure {
                        Failure::Error(e) => e.kind.to_string(),
                        Failure::Panic => "panic".into(),
                    };
                    heard.lock().unwrap().push((name, failure));
                }
            };
            let second = move || {
                let _ = all_called.recv_timeout(DEADLINE);
                second()
            };

            let mut bundle = ThreadBundle::new();
            bundle
                .add(node::<ThreadB>(second).stream())
                .on_first_error(hear("1"))
                .on_first_error(|_| panic_any(Bomb))
                .on_first_error(hear("2"))
                .on_first_error(move |_| drop(called))
                .add(node::<ThreadA>(first).stream());
            let joins = defused(|| std::thread::scope(|s| bundle.start(s).join()));

            assert_eq!(joins.errors().len(), 2);
            let expected = ["1", "2"].map(|name| (name, failure.to_string()));
            assert_eq!(*heard.lock().unwrap(), expected);
        }
    }
}
