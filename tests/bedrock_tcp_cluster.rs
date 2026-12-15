//! Three real ballot-node processes on loopback, keeping their state in Bedrock.
//!
//! The same scenarios as tcp_cluster.rs, started with `--storage bedrock`.
//!
//! Every node listens on port zero and prints the port the system gave it,
//! so no test depends on a fixed port. The test hands the ports to each
//! node on its standard input, waits for a leader by reading what the nodes
//! print, then talks to the cluster over TCP. Dropping the cluster kills the
//! processes and removes their data.
#![cfg(feature = "bedrock")]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ballot::log::ClientId;
use ballot::net::client::TcpClient;
use ballot::types::NodeId;

const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");
const CLIENT: &str = env!("CARGO_BIN_EXE_ballot-client");

/// How long any one wait may take. Generous, so a slow CI machine does not
/// fail a test that is only slow.
const PATIENCE: Duration = Duration::from_secs(45);

/// A scratch directory that goes away with the test.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("ballot-{name}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A node's latest role line: its role and the leader it names.
type View = (String, Option<u64>);

/// One running ballot-node and what it has printed.
struct Proc {
    id: u64,
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
    log: Vec<String>,
}

impl Proc {
    fn spawn(id: u64, listen: &str, dir: &Scratch, peers: Option<&str>) -> Proc {
        let mut command = Command::new(NODE);
        command
            .args(["--id", &id.to_string(), "--listen", listen])
            .arg("--data-dir")
            .arg(dir.0.join(format!("n{id}")))
            .args(["--buffered", "--tick-ms", "20", "--storage", "bedrock"]);
        match peers {
            Some(list) => command.args(["--peers", list]),
            None => command.arg("--peers-stdin"),
        };
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start ballot-node");
        let stdout = child.stdout.take().unwrap();
        let stdin = child.stdin.take();
        let (tx, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    return;
                }
            }
        });
        Proc {
            id,
            child,
            stdin,
            lines,
            log: Vec::new(),
        }
    }

    /// Waits for the line a node prints once it listens, and returns its address.
    fn listening(&mut self) -> SocketAddr {
        let line = self
            .lines
            .recv_timeout(PATIENCE)
            .expect("the node printed nothing");
        line.strip_prefix("listening ")
            .unwrap_or_else(|| panic!("unexpected first line {line:?}"))
            .parse()
            .unwrap()
    }

    fn tell_peers(&mut self, list: &str) {
        let stdin = self.stdin.as_mut().expect("stdin is open");
        writeln!(stdin, "peers {list}").unwrap();
        stdin.flush().unwrap();
    }

    fn drain(&mut self) {
        while let Ok(line) = self.lines.try_recv() {
            self.log.push(line);
        }
    }

    /// The latest role line: role, and the leader it names.
    fn view(&mut self) -> Option<View> {
        self.drain();
        let line = self.log.iter().rev().find(|l| l.starts_with("role "))?;
        let words: Vec<&str> = line.split_whitespace().collect();
        // role <role> term <t> leader <id|none>
        let leader = words
            .get(5)
            .and_then(|w| w.strip_prefix('n'))
            .and_then(|n| n.parse().ok());
        Some((words[1].to_string(), leader))
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill();
    }
}

struct Cluster {
    dir: Scratch,
    procs: Vec<Option<Proc>>,
    addrs: Vec<(NodeId, SocketAddr)>,
}

impl Cluster {
    fn start(name: &str, size: u64) -> Cluster {
        let dir = Scratch::new(name);
        let mut procs: Vec<Proc> = (1..=size)
            .map(|id| Proc::spawn(id, "127.0.0.1:0", &dir, None))
            .collect();
        let addrs: Vec<(NodeId, SocketAddr)> = procs
            .iter_mut()
            .map(|p| (NodeId::new(p.id), p.listening()))
            .collect();
        let list = peer_list(&addrs);
        for proc in &mut procs {
            proc.tell_peers(&list);
        }
        Cluster {
            dir,
            procs: procs.into_iter().map(Some).collect(),
            addrs,
        }
    }

    fn client(&self) -> TcpClient {
        TcpClient::new(ClientId::new(77), self.addrs.clone()).with_deadline(PATIENCE)
    }

    /// Waits until exactly one live node says it leads, every live node
    /// names it and it is not `not_this`. Returns its id.
    fn wait_for_leader(&mut self, not_this: Option<u64>) -> u64 {
        let deadline = Instant::now() + PATIENCE;
        while Instant::now() < deadline {
            let views: Vec<(u64, Option<View>)> = self
                .procs
                .iter_mut()
                .flatten()
                .map(|p| (p.id, p.view()))
                .collect();
            let leaders: Vec<u64> = views
                .iter()
                .filter(|(_, view)| matches!(view, Some((role, _)) if role == "leader"))
                .map(|(id, _)| *id)
                .collect();
            if let [leader] = leaders[..]
                && Some(leader) != not_this
                && views
                    .iter()
                    .all(|(_, view)| matches!(view, Some((_, Some(l))) if *l == leader))
            {
                return leader;
            }
            thread::sleep(Duration::from_millis(25));
        }
        panic!("no leader after {PATIENCE:?}");
    }

    /// Waits for node `id`'s own state to hold `want` at `key`, where
    /// `None` means the key is gone.
    fn wait_for_value(&self, id: u64, key: &str, want: Option<&str>) {
        let client = self.client();
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Ok(value) = client.local_get(NodeId::new(id), key.as_bytes())
                && value.as_deref() == want.map(str::as_bytes)
            {
                return;
            }
            assert!(Instant::now() < deadline, "n{id} never held {key}={want:?}");
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn kill(&mut self, id: u64) {
        let slot = &mut self.procs[id as usize - 1];
        slot.take().expect("node is running").kill();
    }
}

fn peer_list(addrs: &[(NodeId, SocketAddr)]) -> String {
    addrs
        .iter()
        .map(|(id, addr)| format!("{}={addr}", id.get()))
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn three_processes_elect_a_leader_and_replicate_a_write() {
    let mut cluster = Cluster::start("replicate", 3);
    let leader = cluster.wait_for_leader(None);
    assert!((1..=3).contains(&leader));
    let mut client = cluster.client();

    assert_eq!(client.put(b"greeting", b"hello").unwrap(), None);
    for id in 1..=3 {
        cluster.wait_for_value(id, "greeting", Some("hello"));
    }
    assert_eq!(client.get(b"greeting").unwrap(), Some(b"hello".to_vec()));
    assert_eq!(client.get(b"absent").unwrap(), None);
    assert_eq!(
        client.put(b"greeting", b"hi").unwrap(),
        Some(b"hello".to_vec())
    );
    assert_eq!(client.delete(b"greeting").unwrap(), Some(b"hi".to_vec()));
    for id in 1..=3 {
        cluster.wait_for_value(id, "greeting", None);
    }
}

#[test]
fn the_command_line_client_writes_and_reads_through_the_cluster() {
    let mut cluster = Cluster::start("cli", 3);
    cluster.wait_for_leader(None);
    let nodes = peer_list(&cluster.addrs);
    let run = |args: &[&str]| {
        Command::new(CLIENT)
            .args(["--nodes", &nodes, "--timeout-secs", "30"])
            .args(args)
            .output()
            .unwrap()
    };

    let put = run(&["put", "color", "blue"]);
    assert!(put.status.success());
    assert_eq!(String::from_utf8_lossy(&put.stdout).trim(), "OK");
    let get = run(&["get", "color"]);
    assert!(get.status.success());
    assert_eq!(String::from_utf8_lossy(&get.stdout).trim(), "blue");
    cluster.wait_for_value(2, "color", Some("blue"));
    let local = run(&["local-get", "2", "color"]);
    assert_eq!(String::from_utf8_lossy(&local.stdout).trim(), "blue");
    let missing = run(&["get", "nothing"]);
    assert_eq!(missing.status.code(), Some(3));
    assert_eq!(run(&["frob"]).status.code(), Some(2));
}

#[test]
fn each_node_keeps_its_state_in_a_bedrock_journal() {
    let mut cluster = Cluster::start("journals", 3);
    cluster.wait_for_leader(None);
    let mut client = cluster.client();
    client.put(b"k", b"v").unwrap();
    for id in 1..=3 {
        cluster.wait_for_value(id, "k", Some("v"));
        let dir = cluster.dir.0.join(format!("n{id}"));
        assert!(dir.join("raftlog").is_file(), "n{id} has no raftlog");
        assert!(!dir.join("log").exists(), "n{id} wrote Ballot's own log");
    }
}

#[test]
fn the_cluster_keeps_serving_after_the_leader_dies_and_the_node_rejoins() {
    let mut cluster = Cluster::start("failover", 3);
    let first = cluster.wait_for_leader(None);
    let mut client = cluster.client();
    assert_eq!(client.put(b"before", b"1").unwrap(), None);
    for id in 1..=3 {
        cluster.wait_for_value(id, "before", Some("1"));
    }

    cluster.kill(first);
    let second = cluster.wait_for_leader(Some(first));
    assert_ne!(first, second);
    assert_eq!(client.put(b"after", b"2").unwrap(), None);
    assert_eq!(client.get(b"before").unwrap(), Some(b"1".to_vec()));

    // The old leader comes back on its old address from its own data.
    let addr = cluster.addrs[first as usize - 1].1;
    let list = peer_list(&cluster.addrs);
    let rejoined = Proc::spawn(first, &addr.to_string(), &cluster.dir, Some(&list));
    cluster.procs[first as usize - 1] = Some(rejoined);
    cluster.wait_for_value(first, "before", Some("1"));
    cluster.wait_for_value(first, "after", Some("2"));
    cluster.wait_for_leader(None);
    assert_eq!(client.get(b"after").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn a_node_refuses_bad_arguments() {
    let output = Command::new(NODE).arg("--id").arg("0").output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("usage:"));
}
