//! Runs `scripts/netns-rehearsal.sh`: two network namespaces with their own
//! addresses, joined by a virtual cable. Each "machine" starts only its own
//! nodes, writes on one and reads on the other, loses a node, loses its link
//! and recovers. The test is skipped where unprivileged namespaces are not
//! allowed, which the script reports with exit code 77.

use std::path::{Path, PathBuf};
use std::process::Command;

const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");
const SKIPPED: i32 = 77;

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/netns-rehearsal.sh")
}

#[test]
fn two_namespaces_with_a_cable_between_them_keep_serving() {
    if Command::new("bash").arg("--version").output().is_err() {
        return;
    }
    let bin = Path::new(NODE).parent().expect("the binary has a folder");
    let output = Command::new("bash")
        .arg(script())
        .env("BALLOT_BIN", bin)
        .output()
        .expect("run the script");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if output.status.code() == Some(SKIPPED) {
        eprintln!("skipped: {text}");
        return;
    }
    assert!(output.status.success(), "the rehearsal failed:\n{text}");
    for step in [
        "B holds greeting=hello",
        "n2 and n3 serve and agree without n1",
        "n1 caught up",
        "A's two nodes keep serving and B refuses writes",
        "n3 caught up",
    ] {
        assert!(text.contains(step), "missing {step:?} in:\n{text}");
    }
    assert!(text.trim_end().ends_with("PASS"), "{text}");
}
