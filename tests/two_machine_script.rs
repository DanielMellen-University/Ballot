//! Runs `scripts/two-machine-demo.sh local`, the rehearsal of the demo on
//! loopback, and checks that it passes. The script starts real
//! `ballot-node` processes from one cluster file, writes through one
//! "machine", reads from the other, kills a node and restarts it.

use std::path::{Path, PathBuf};
use std::process::Command;

const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/two-machine-demo.sh")
}

fn bash_is_here() -> bool {
    Command::new("bash").arg("--version").output().is_ok()
}

/// Runs the rehearsal with `nodes` nodes and ports from `base` up.
fn rehearse(nodes: u32, base: u32) -> String {
    let bin = Path::new(NODE).parent().expect("the binary has a folder");
    let output = Command::new("bash")
        .arg(script())
        .arg("local")
        .env("BALLOT_BIN", bin)
        .env("BALLOT_LAYOUT", nodes.to_string())
        .env("BALLOT_BASE_PORT", base.to_string())
        .output()
        .expect("run the script");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "the rehearsal failed:\n{text}");
    text
}

#[test]
fn the_three_node_rehearsal_passes() {
    if !bash_is_here() {
        return;
    }
    let base = 22_000 + (std::process::id() % 700) * 8;
    let text = rehearse(3, base);
    assert!(text.contains("B's nodes hold greeting=hello"), "{text}");
    assert!(text.trim_end().ends_with("PASS"), "{text}");
}

#[test]
fn the_five_node_rehearsal_passes() {
    if !bash_is_here() {
        return;
    }
    let base = 28_000 + (std::process::id() % 400) * 8;
    let text = rehearse(5, base);
    assert!(text.contains("n1 caught up"), "{text}");
    assert!(text.trim_end().ends_with("PASS"), "{text}");
}
