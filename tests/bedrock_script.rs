//! The loopback rehearsal of the two-machine demo, with every node keeping its
//! state in Bedrock.
#![cfg(feature = "bedrock")]

use std::path::{Path, PathBuf};
use std::process::Command;

const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/two-machine-demo.sh")
}

#[test]
fn the_rehearsal_passes_with_bedrock_storage() {
    if Command::new("bash").arg("--version").output().is_err() {
        return;
    }
    let bin = Path::new(NODE).parent().expect("the binary has a folder");
    let base = 31_000 + (std::process::id() % 200) * 8;
    let output = Command::new("bash")
        .arg(script())
        .arg("local")
        .env("BALLOT_BIN", bin)
        .env("BALLOT_STORAGE", "bedrock")
        .env("BALLOT_BASE_PORT", base.to_string())
        .output()
        .expect("run the script");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "the rehearsal failed:\n{text}");
    assert!(text.trim_end().ends_with("PASS"), "{text}");
}
