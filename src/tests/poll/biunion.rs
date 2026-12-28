//! What we want a biunion for: audio comes in on the left while config updates on the right change how
//! we process it.

use crate::biunion;
use crate::biunion::Inputs;
use crate::edge::sync::tests::join_within;
use crate::error::Error;
use crate::poll::future::{self, Input, Sender};
use crate::poll::{self, try_join};
use crate::sync::Receiver;
use crate::tests::support::ends;
use crate::thread::Join;
use crate::{At, Closeable, Message, Pushable, Pushes, Trackable, Via, Writes};
use core::cell::Cell;

crate::thread_id!(IoThread);

/// Config update: just a multiplier.
#[derive(Clone, Debug)]
struct Config {
    multiplier: usize,
}

/// Scales the left input's audio by the multiplier last read from the right one's config.
async fn apply_config(
    Inputs { left, right }: Inputs<future::Receiver<usize>, future::Receiver<Config>>,
    output: Sender<usize>,
) -> Result<(), Error> {
    let multiplier = Cell::new(1);
    let audio = async {
        while let Input::Data(frame) = left.recv().await? {
            output.send(frame * multiplier.get()).await?;
        }
        Ok(())
    };
    let config = async {
        while let Input::Data(config) = right.recv().await? {
            multiplier.set(config.multiplier);
        }
        Ok(())
    };
    try_join(audio, config).await.map(drop)
}

async fn double(input: future::Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
    while let Input::Data(value) = input.recv().await? {
        output.send(value * 2).await?;
    }
    Ok(())
}

#[test]
fn biunion_audio_with_config() {
    ends(|| {
        let mut async_thread = poll::Thread::<IoThread>::new();

        let mut node = async_thread
            .biunion(apply_config)
            .at(biunion::Left)
            .input()
            .at(biunion::Right)
            .input()
            .output();

        let mut audio_writer = node.at_ref(biunion::Left).writer().unwrap();
        let mut config_writer = node.at_ref(biunion::Right).writer().unwrap();

        let output_edge = Receiver::new();
        node.pushes(&output_edge).unwrap();

        async_thread.add(node);
        std::thread::scope(|s| {
            let handle = async_thread.start(s);

            // Send audio with default multiplier (1)
            audio_writer.push(Message::Data(10)).unwrap();
            assert_eq!(output_edge.read_front().unwrap(), Message::Data(10)); // 10 * 1

            // Update config: multiplier = 3
            config_writer
                .push(Message::Data(Config { multiplier: 3 }))
                .unwrap();

            // Send marker on config to synchronize — when it arrives on output,
            // we know the config update was processed.
            config_writer.push(Message::Marker("sync".into())).unwrap();
            assert!(matches!(
                output_edge.read_front().unwrap(),
                Message::Marker(_)
            ));

            // Send more audio with new multiplier
            audio_writer.push(Message::Data(10)).unwrap();
            assert_eq!(output_edge.read_front().unwrap(), Message::Data(30)); // 10 * 3

            // The node ends with its last side: close both.
            audio_writer.close().unwrap();
            config_writer.close().unwrap();

            assert!(matches!(handle.join(), Join::Ok));
        });
    })
}

/// Audio comes from an async parent (line node that doubles), config from sync.
/// parent (doubles) → biunion (applies config multiplier) → output
#[test]
fn biunion_with_async_parent() {
    ends(|| {
        let mut async_thread = poll::Thread::<IoThread>::new();

        let parent = async_thread.line(double).input();

        // Writer pushes into parent
        let mut audio_writer = parent.writer().unwrap();

        let mut node = parent
            .via(async_thread.biunion(apply_config).at(biunion::Left))
            .unwrap()
            .at(biunion::Right)
            .input()
            .output();

        let mut config_writer = node.at_ref(biunion::Right).writer().unwrap();

        let output_edge = Receiver::new();
        node.pushes(&output_edge).unwrap();

        async_thread.add(node);
        std::thread::scope(|s| {
            let handle = async_thread.start(s);

            // Audio 5 → parent doubles → 10 → biunion (multiplier=1) → 10
            audio_writer.push(Message::Data(5)).unwrap();
            assert_eq!(output_edge.read_front().unwrap(), Message::Data(10));

            // Update config: multiplier = 3
            config_writer
                .push(Message::Data(Config { multiplier: 3 }))
                .unwrap();
            config_writer.push(Message::Marker("sync".into())).unwrap();
            assert!(matches!(
                output_edge.read_front().unwrap(),
                Message::Marker(_)
            ));

            // Audio 5 → parent doubles → 10 → biunion (multiplier=3) → 30
            audio_writer.push(Message::Data(5)).unwrap();
            assert_eq!(output_edge.read_front().unwrap(), Message::Data(30));

            audio_writer.close().unwrap();
            config_writer.close().unwrap();
            assert!(matches!(handle.join(), Join::Ok));
        });
    })
}

/// Forwards left data plus 100, until left ends; right is drained alongside.
async fn left_plus_hundred(
    Inputs { left, right }: Inputs<future::Receiver<usize>>,
    output: Sender<usize>,
) -> Result<(), Error> {
    let forward = async {
        while let Input::Data(value) = left.recv().await? {
            output.send(value + 100).await?;
        }
        Ok(())
    };
    let drain = async {
        while let Input::Data(_) = right.recv().await? {}
        Ok(())
    };
    try_join(forward, drain).await.map(drop)
}

/// A biunion minted before its parent, its output resolved before its inputs.
#[test]
fn biunion_mints_and_resolves_in_any_order() -> Result<(), Error> {
    ends(|| {
        let mut thread = poll::Thread::<IoThread>::new();
        let merge = thread.biunion(left_plus_hundred).output();
        let parent = thread.line(double).input();
        let mut writer = parent.writer()?;
        let mut merge = parent
            .via(merge.at(biunion::Left))?
            .at(biunion::Right)
            .input();
        let mut right = merge.at_ref(biunion::Right).writer::<usize>()?;
        let output = Receiver::new();
        merge.pushes(&output)?;
        thread.add(merge);

        std::thread::scope(|s| -> Result<(), Error> {
            let handle = thread.start(s);
            writer.push(Message::Data(1))?;
            assert_eq!(output.read_front()?, Message::Data(102));
            writer.close()?;
            right.close()?;
            assert!(matches!(handle.join(), Join::Ok));
            Ok(())
        })
    })
}

/// A minted biunion never wired nor added leaves its reserved slots empty: the thread fails at
/// build.
#[test]
fn forgotten_biunion_fails_at_build() {
    let mut thread = poll::Thread::<IoThread>::new();
    let _orphan =
        thread.biunion::<usize, usize, usize, Trackable<&'static str>, _, _, _>(left_plus_hundred);
    let node = thread.line(double).input();
    let _writer = node.writer::<usize>().unwrap();
    thread.add(node);

    // On a thread of its own, since the scope would wait for a thread that never fails.
    let run = std::thread::spawn(move || std::thread::scope(|s| thread.start(s).join()));
    match join_within(run) {
        Join::Error(e) => assert!(e.to_string().contains("slot 0 is empty"), "{e}"),
        _ => panic!("expected a slot-empty build error"),
    }
}
