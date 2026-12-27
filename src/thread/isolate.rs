use core::mem::forget;
use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

/// Runs `code` and returns whether it panicked, so that a panic in user code doesn't take the
/// thread down with it. `eprintln!` needs this too, since it panics when stderr can't be written.
///
/// The panic's payload is also user code and its `Drop` may panic. So we drop it here, isolated as
/// well, and leak what that throws.
pub(crate) fn isolate(code: impl FnOnce()) -> bool {
    let Err(payload) = catch_unwind(AssertUnwindSafe(code)) else {
        return false;
    };
    if let Err(thrown) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        forget(thrown);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::isolate;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::thread::fixtures::{Bomb, closes, defused, fails, node, panics};
    use crate::thread::{DefaultThread, Join, ThreadBundle};
    use crate::work::{Streams, ThreadStream};
    use crate::{error::Error, poll};
    use alloc::sync::Arc;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::panic::panic_any;
    use std::process::Command;
    use std::{env, io};

    #[test]
    fn a_panic_is_told_and_its_payload_dropped() {
        assert!(!isolate(|| ()));

        let payload = Arc::new(());
        let thrown = payload.clone();
        assert!(isolate(|| panic_any(thrown)));
        assert_eq!(Arc::strong_count(&payload), 1);

        assert!(defused(|| isolate(|| panic_any(Bomb))));
    }

    /// `eprintln!` panics when nobody reads stderr. We run this test once more in a process of its
    /// own, since we can only take the stderr from a whole process.
    #[test]
    fn a_thread_ends_the_same_without_a_stderr() {
        const ALONE: &str = "AREAMY_WITHOUT_STDERR";
        if env::var_os(ALONE).is_none() {
            let (reader, stderr) = io::pipe().unwrap();
            drop(reader);
            let test = "thread::isolate::tests::a_thread_ends_the_same_without_a_stderr";
            let alone = Command::new(env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(ALONE, "1")
                .stderr(stderr)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&alone.stdout);
            assert!(alone.status.success(), "{}\n{said}", alone.status);
            assert!(said.contains("1 passed"), "{said}");
            return;
        }
        let _deadline = deadline(DEADLINE);

        let called = AtomicUsize::new(0);
        let stream = |turn: fn() -> Result<(), Error>| -> ThreadStream<'_, DefaultThread> {
            let mut stream = node(turn).stream();
            stream.on_done(|_| {
                called.fetch_add(1, Ordering::SeqCst);
                panic!()
            });
            stream
        };
        let mut unbuildable = poll::Thread::<DefaultThread>::new();
        unbuildable.reserve();
        let mut bundle = ThreadBundle::new();
        bundle
            .add(stream(closes))
            .add(stream(fails))
            .add(stream(panics))
            .add(unbuildable)
            .on_first_error(|_| panic!())
            .on_first_error(|_| {
                called.fetch_add(1, Ordering::SeqCst);
            });
        let joins = std::thread::scope(|s| bundle.start(s).join());
        assert!(
            matches!(
                joins[..],
                [Join::Ok, Join::Error(_), Join::Panic(_), Join::Error(_)]
            ),
            "{joins:?}"
        );
        assert_eq!(called.load(Ordering::SeqCst), 4);
    }
}
