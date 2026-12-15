//! The command-line programs: help, version, usage errors and exit codes.

use std::process::{Command, Output};

const CLIENT: &str = env!("CARGO_BIN_EXE_ballot-client");
const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");

fn run(bin: &str, args: &[&str]) -> Output {
    Command::new(bin)
        .args(args)
        .output()
        .expect("run the program")
}

fn code(out: &Output) -> i32 {
    out.status.code().expect("exited")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn help_goes_to_stdout_and_succeeds() {
    for (bin, flag, word) in [
        (CLIENT, "--help", "exit codes:"),
        (CLIENT, "-h", "local-get NODE KEY"),
        (NODE, "--help", "--data-dir DIR"),
        (NODE, "-h", "peers (give one):"),
    ] {
        let out = run(bin, &[flag]);
        assert_eq!(code(&out), 0, "{bin} {flag}");
        assert!(text(&out.stdout).contains(word), "{bin} {flag}");
        assert!(out.stderr.is_empty(), "{bin} {flag}");
    }
}

#[test]
fn version_prints_the_crate_version() {
    for bin in [CLIENT, NODE] {
        let out = run(bin, &["--version"]);
        assert_eq!(code(&out), 0);
        assert!(text(&out.stdout).ends_with(concat!(env!("CARGO_PKG_VERSION"), "\n")));
    }
}

#[test]
fn bad_client_lines_exit_with_2_and_show_usage() {
    let nodes = "1=127.0.0.1:1";
    for args in [
        vec![],
        vec!["get", "k"],
        vec!["--nodes", nodes],
        vec!["--nodes", nodes, "put", "k"],
        vec!["--nodes", nodes, "frob", "k"],
        vec!["--nodes", nodes, "--timeout-secs", "0", "get", "k"],
        vec!["--nodes", nodes, "--cluster", "x", "get", "k"],
        vec!["--nodes", "nonsense", "get", "k"],
        vec!["--wat"],
    ] {
        let out = run(CLIENT, &args);
        assert_eq!(code(&out), 2, "{args:?}");
        let err = text(&out.stderr);
        assert!(err.starts_with("ballot-client: "), "{args:?}: {err}");
        assert!(err.contains("usage: ballot-client"), "{args:?}: {err}");
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn bad_node_lines_exit_with_2_and_show_usage() {
    for args in [
        vec![],
        vec!["--id", "1"],
        vec!["--id", "x", "--data-dir", "d", "--peers", "1=127.0.0.1:1"],
        vec!["--wat"],
    ] {
        let out = run(NODE, &args);
        assert_eq!(code(&out), 2, "{args:?}");
        let err = text(&out.stderr);
        assert!(err.starts_with("ballot-node: "), "{args:?}: {err}");
        assert!(err.contains("usage: ballot-node"), "{args:?}: {err}");
    }
}

#[test]
fn a_client_that_reaches_no_node_exits_with_1() {
    let out = run(
        CLIENT,
        &[
            "--nodes",
            "1=127.0.0.1:1",
            "--timeout-secs",
            "1",
            "get",
            "k",
        ],
    );
    assert_eq!(code(&out), 1);
    assert!(text(&out.stderr).contains("no node answered in time"));
}
