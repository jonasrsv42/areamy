//! How many errors each wrong graph prints: `scripts/diagnostics-check.sh` as a test.

use std::process::Command;

/// Ignored: it builds the library again and compiles every case.
#[cfg(unix)]
#[test]
#[ignore = "slow: `cargo test -- --ignored diagnostics`"]
fn diagnostics_match_expected() {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/diagnostics-check.sh");
    let output = Command::new(script)
        .output()
        .expect("scripts/diagnostics-check.sh runs");
    assert!(
        output.status.success(),
        "{script} failed\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}
