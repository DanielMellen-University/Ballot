//! The command-line programs: help, version, usage errors and exit codes.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use common::TempDir;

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

/// Three ballot-node processes on ports the system picks, stopped on drop.
struct Cluster {
    _dir: TempDir,
    nodes: Vec<(Child, ChildStdin)>,
    /// ADDR list for --nodes.
    nodes_arg: String,
}

impl Cluster {
    fn start(name: &str) -> Cluster {
        let dir = TempDir::new(name);
        let mut nodes: Vec<(Child, ChildStdin)> = Vec::new();
        let mut addrs = Vec::new();
        for id in 1..=3u64 {
            let mut child = Command::new(NODE)
                .args(["--id", &id.to_string(), "--listen", "127.0.0.1:0"])
                .arg("--data-dir")
                .arg(dir.path().join(format!("n{id}")))
                .args(["--buffered", "--peers-stdin"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .expect("start ballot-node");
            let stdout = child.stdout.take().unwrap();
            let (tx, lines) = mpsc::channel::<String>();
            thread::spawn(move || {
                for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                    // Keep reading after the first line so the node never sees
                    // a closed stdout.
                    let _ = tx.send(line);
                }
            });
            let first = lines
                .recv_timeout(Duration::from_secs(30))
                .expect("the node printed nothing");
            let addr: SocketAddr = first.strip_prefix("listening ").unwrap().parse().unwrap();
            addrs.push(format!("{id}={addr}"));
            let stdin = child.stdin.take().unwrap();
            nodes.push((child, stdin));
        }
        let list = addrs.join(",");
        for (_, stdin) in &mut nodes {
            writeln!(stdin, "peers {list}").unwrap();
        }
        Cluster {
            _dir: dir,
            nodes,
            nodes_arg: list,
        }
    }

    fn client(&self, args: &[&str]) -> Output {
        let mut all = vec!["--nodes", &self.nodes_arg, "--timeout-secs", "20"];
        all.extend_from_slice(args);
        run(CLIENT, &all)
    }

    /// Runs a client command until it succeeds or the time runs out, since
    /// the cluster needs a moment to elect a leader.
    fn client_ok(&self, args: &[&str]) -> Output {
        for _ in 0..30 {
            let out = self.client(args);
            if code(&out) == 0 {
                return out;
            }
            thread::sleep(Duration::from_millis(300));
        }
        self.client(args)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for (child, _) in &mut self.nodes {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn client_exit_codes_follow_the_result_of_each_command() {
    let cluster = Cluster::start("cli-exit");
    let out = cluster.client_ok(&["put", "greeting", "hello there"]);
    assert_eq!(code(&out), 0, "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "OK\n");

    let out = cluster.client(&["get", "greeting"]);
    assert_eq!(code(&out), 0);
    assert_eq!(text(&out.stdout), "hello there\n");

    let out = cluster.client(&["local-get", "2", "greeting"]);
    assert_eq!(code(&out), 0);
    assert_eq!(text(&out.stdout), "hello there\n");

    let out = cluster.client(&["get", "missing"]);
    assert_eq!(code(&out), 3);
    assert_eq!(text(&out.stderr), "(nil)\n");
    assert!(out.stdout.is_empty());

    let out = cluster.client(&["del", "greeting"]);
    assert_eq!(code(&out), 0);
    let out = cluster.client(&["get", "greeting"]);
    assert_eq!(code(&out), 3);
}

impl Cluster {
    /// Runs `shell` with `input` on standard input.
    fn shell(&self, input: &str) -> Output {
        let mut child = Command::new(CLIENT)
            .args(["--nodes", &self.nodes_arg, "--timeout-secs", "20", "shell"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start shell");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        child.wait_with_output().expect("shell finished")
    }
}

#[test]
fn the_shell_runs_commands_from_standard_input() {
    let cluster = Cluster::start("cli-shell");
    cluster.client_ok(&["put", "warmup", "1"]);
    let out = cluster.shell(
        "put greeting \"hello there\"\nget greeting\nget missing\n# a comment\n\nput greeting again\nget greeting\n",
    );
    assert_eq!(code(&out), 0);
    assert_eq!(text(&out.stdout), "OK\nhello there\nOK\nagain\n");
    assert_eq!(text(&out.stderr), "(nil)\n");
    assert!(!text(&out.stdout).contains("ballot>"));
}

#[test]
fn the_shell_reports_bad_lines_and_keeps_going() {
    let cluster = Cluster::start("cli-shell-bad");
    cluster.client_ok(&["put", "warmup", "1"]);
    let out = cluster.shell("frob x\nput k\nget \"open\nshell\nput k v\nget k\nquit\nget k\n");
    assert_eq!(code(&out), 0);
    let err = text(&out.stderr);
    assert!(err.contains("unknown command \"frob\""), "{err}");
    assert!(
        err.contains("put is put KEY VALUE, got 1 argument"),
        "{err}"
    );
    assert!(err.contains("a quote is not closed"), "{err}");
    assert!(
        err.contains("shell cannot be started from inside the shell"),
        "{err}"
    );
    assert_eq!(text(&out.stdout), "OK\nv\n");
}
