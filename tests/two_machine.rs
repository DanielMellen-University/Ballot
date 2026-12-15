//! The two-machine layout on one machine.
//!
//! Real machines cannot be used here, so each "machine" is a loopback
//! address: side A is 127.0.0.1 and side B is 127.0.0.2. Nodes are started
//! exactly as the demo script starts them, from one cluster file shared by all
//! of them with no `--listen`, so each binds every interface at its own port.
//! The tests write through one side and read from the other, then kill nodes.

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ballot::log::ClientId;
use ballot::net::client::TcpClient;
use ballot::types::NodeId;

const NODE: &str = env!("CARGO_BIN_EXE_ballot-node");

/// How long any one wait may take. Generous, so a slow CI machine does not
/// fail a test that is only slow.
const PATIENCE: Duration = Duration::from_secs(45);

static NEXT_CLIENT: AtomicU64 = AtomicU64::new(1);

/// One of the two machines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    A,
    B,
}

impl Side {
    fn ip(self) -> &'static str {
        match self {
            Side::A => "127.0.0.1",
            Side::B => "127.0.0.2",
        }
    }
}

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

static NEXT_PORT: AtomicU64 = AtomicU64::new(0);

/// Hands out `count` ports nobody is listening on. They come from below the
/// range the system uses for outgoing connections, since a node dialing a peer
/// can otherwise take a port another test is about to listen on.
fn free_ports(count: usize) -> Vec<u16> {
    let start = 20_000 + (u64::from(std::process::id()) * 97) % 8_000;
    let mut ports = Vec::new();
    while ports.len() < count {
        let port = start + NEXT_PORT.fetch_add(1, Ordering::Relaxed) % 8_000;
        let port = u16::try_from(port).unwrap();
        if TcpListener::bind(("0.0.0.0", port)).is_ok() {
            ports.push(port);
        }
    }
    ports
}

/// A node's latest role line: its role and the leader it names.
type View = (String, Option<u64>);

/// One running ballot-node and what it has printed.
struct Proc {
    id: u64,
    child: Child,
    lines: Receiver<String>,
    log: Vec<String>,
}

impl Proc {
    fn spawn(id: u64, dir: &Scratch, conf: &PathBuf) -> Proc {
        let mut child = Command::new(NODE)
            .args(["--id", &id.to_string()])
            .arg("--data-dir")
            .arg(dir.0.join(format!("n{id}")))
            .arg("--cluster")
            .arg(conf)
            .args(["--buffered", "--tick-ms", "20"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start ballot-node");
        let stdout = child.stdout.take().expect("piped stdout");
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
            lines,
            log: Vec::new(),
        }
    }

    /// Waits for the line a node prints once it listens. False if the node
    /// exited first.
    fn listens(&mut self) -> bool {
        loop {
            match self.lines.recv_timeout(PATIENCE) {
                Ok(line) => {
                    let listening = line.starts_with("listening ");
                    self.log.push(line);
                    if listening {
                        return true;
                    }
                }
                Err(_) => return false,
            }
        }
    }

    /// The latest role line: role, and the leader it names.
    fn view(&mut self) -> Option<View> {
        while let Ok(line) = self.lines.try_recv() {
            self.log.push(line);
        }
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

/// A cluster split across the two sides.
struct Layout {
    dir: Scratch,
    conf: PathBuf,
    /// Where node `i + 1` lives and the address it advertises.
    nodes: Vec<(Side, SocketAddr)>,
    procs: Vec<Option<Proc>>,
}

impl Layout {
    /// Starts one node per entry of `sides`, node `i + 1` on `sides[i]`.
    /// On a shared machine something else can take a chosen port, so a node
    /// that cannot listen sends the whole layout back for new ports.
    fn start(name: &str, sides: &[Side]) -> Layout {
        for _ in 0..5 {
            if let Some(layout) = Layout::try_start(name, sides) {
                return layout;
            }
        }
        panic!("some node could not listen in five tries");
    }

    fn try_start(name: &str, sides: &[Side]) -> Option<Layout> {
        let dir = Scratch::new(name);
        let ports = free_ports(sides.len());
        let nodes: Vec<(Side, SocketAddr)> = sides
            .iter()
            .zip(&ports)
            .map(|(side, port)| (*side, format!("{}:{port}", side.ip()).parse().unwrap()))
            .collect();
        let text: String = nodes
            .iter()
            .enumerate()
            .map(|(i, (_, addr))| format!("{}={addr}\n", i + 1))
            .collect();
        let conf = dir.0.join("cluster.conf");
        fs::write(&conf, text).unwrap();
        let mut procs: Vec<Proc> = (1..=sides.len() as u64)
            .map(|id| Proc::spawn(id, &dir, &conf))
            .collect();
        if !procs.iter_mut().all(Proc::listens) {
            return None;
        }
        Some(Layout {
            dir,
            conf,
            nodes,
            procs: procs.into_iter().map(Some).collect(),
        })
    }

    fn ids_on(&self, side: Side) -> Vec<u64> {
        (1..)
            .zip(&self.nodes)
            .filter(|(_, (s, _))| *s == side)
            .map(|(id, _)| id)
            .collect()
    }

    /// A client run from `side`: its own nodes come first, so it asks them
    /// first and is sent on to the leader when the leader is on the other side.
    fn client_on(&self, side: Side) -> TcpClient {
        let mut nodes: Vec<(bool, NodeId, SocketAddr)> = (1..)
            .zip(&self.nodes)
            .map(|(id, (s, addr))| (*s != side, NodeId::new(id), *addr))
            .collect();
        nodes.sort();
        let nodes = nodes.into_iter().map(|(_, id, addr)| (id, addr)).collect();
        // Every client gets its own id: the nodes drop a repeat of a request id.
        let id = NEXT_CLIENT.fetch_add(1, Ordering::Relaxed);
        TcpClient::new(ClientId::new(id), nodes).with_deadline(PATIENCE)
    }

    /// Waits until exactly one live node says it leads and every live node
    /// names it. Returns its id.
    fn wait_for_leader(&mut self) -> u64 {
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
                && views
                    .iter()
                    .all(|(_, view)| matches!(view, Some((_, Some(l))) if *l == leader))
            {
                return leader;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let logs: Vec<String> = self
            .procs
            .iter_mut()
            .flatten()
            .map(|p| {
                p.view();
                format!("n{}: {:?}", p.id, p.log)
            })
            .collect();
        panic!("no leader after {PATIENCE:?}\n{}", logs.join("\n"));
    }

    /// Waits for node `id`'s own state to hold `want` at `key`.
    fn wait_for_value(&self, id: u64, key: &str, want: Option<&str>) {
        let client = self.client_on(self.nodes[id as usize - 1].0);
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
}

impl Layout {
    fn kill(&mut self, id: u64) {
        let slot = &mut self.procs[id as usize - 1];
        slot.take().expect("node is running").kill();
    }

    /// Starts a killed node again on the same data directory.
    fn restart(&mut self, id: u64) {
        assert!(self.procs[id as usize - 1].is_none(), "n{id} is running");
        self.procs[id as usize - 1] = Some(Proc::spawn(id, &self.dir, &self.conf));
    }

    fn alive(&self) -> Vec<u64> {
        (1..)
            .zip(&self.procs)
            .filter(|(_, p)| p.is_some())
            .map(|(id, _)| id)
            .collect()
    }
}

#[test]
fn a_write_on_one_side_is_read_on_the_other() {
    let mut layout = Layout::start("sides", &[Side::A, Side::A, Side::B]);
    layout.wait_for_leader();
    let mut writer = layout.client_on(Side::A);
    assert_eq!(writer.put(b"greeting", b"hello").unwrap(), None);

    // The node on the other side holds it in its own state, and a client run
    // from that side reads it through the leader.
    layout.wait_for_value(3, "greeting", Some("hello"));
    let mut reader = layout.client_on(Side::B);
    assert_eq!(reader.get(b"greeting").unwrap(), Some(b"hello".to_vec()));

    // And the other way round.
    assert_eq!(reader.put(b"reply", b"hi").unwrap(), None);
    for id in layout.ids_on(Side::A) {
        layout.wait_for_value(id, "reply", Some("hi"));
    }
}

#[test]
fn killing_any_one_node_keeps_a_majority_serving() {
    for victim in 1..=3 {
        let mut layout = Layout::start("kill-one", &[Side::A, Side::A, Side::B]);
        layout.wait_for_leader();
        let mut client = layout.client_on(Side::A);
        client.put(b"before", b"1").unwrap();
        for id in layout.alive() {
            layout.wait_for_value(id, "before", Some("1"));
        }

        layout.kill(victim);
        // A write from each side goes through the two nodes left, and each
        // survivor ends up with both.
        let mut near = layout.client_on(Side::A);
        let mut far = layout.client_on(Side::B);
        assert_eq!(near.put(b"after", b"2").unwrap(), None, "kill n{victim}");
        assert_eq!(
            far.get(b"after").unwrap(),
            Some(b"2".to_vec()),
            "kill n{victim}"
        );
        assert_eq!(
            far.get(b"before").unwrap(),
            Some(b"1".to_vec()),
            "kill n{victim}"
        );
        for id in layout.alive() {
            layout.wait_for_value(id, "after", Some("2"));
        }
    }
}

#[test]
fn losing_the_machine_with_the_majority_stops_writes_until_it_returns() {
    let mut layout = Layout::start("lose-majority", &[Side::A, Side::A, Side::B]);
    layout.wait_for_leader();
    let mut client = layout.client_on(Side::B);
    client.put(b"kept", b"safe").unwrap();
    for id in layout.alive() {
        layout.wait_for_value(id, "kept", Some("safe"));
    }

    // Side A holds two of three nodes. Without them nothing can commit, and
    // the node left on side B must not pretend otherwise.
    for id in layout.ids_on(Side::A) {
        layout.kill(id);
    }
    let mut stalled = layout
        .client_on(Side::B)
        .with_deadline(Duration::from_secs(3));
    assert!(stalled.put(b"stalled", b"no").is_err());
    let lone = layout.client_on(Side::B);
    assert_eq!(
        lone.local_get(NodeId::new(3), b"kept").unwrap(),
        Some(b"safe".to_vec()),
        "a local read still answers from what the node already applied"
    );

    for id in layout.ids_on(Side::A) {
        layout.restart(id);
    }
    layout.wait_for_leader();
    let mut again = layout.client_on(Side::A);
    assert_eq!(again.get(b"kept").unwrap(), Some(b"safe".to_vec()));
    again.put(b"later", b"ok").unwrap();
    for id in layout.alive() {
        layout.wait_for_value(id, "later", Some("ok"));
    }
}

#[test]
fn five_nodes_survive_losing_the_smaller_machine() {
    // Three on side A, two on side B: B can go away entirely.
    let mut layout = Layout::start("five", &[Side::A, Side::A, Side::A, Side::B, Side::B]);
    layout.wait_for_leader();
    let mut client = layout.client_on(Side::B);
    client.put(b"x", b"1").unwrap();
    for id in layout.alive() {
        layout.wait_for_value(id, "x", Some("1"));
    }

    for id in layout.ids_on(Side::B) {
        layout.kill(id);
    }
    layout.wait_for_leader();
    let mut survivor = layout.client_on(Side::A);
    assert_eq!(survivor.get(b"x").unwrap(), Some(b"1".to_vec()));
    survivor.put(b"y", b"2").unwrap();
    for id in layout.ids_on(Side::A) {
        layout.wait_for_value(id, "y", Some("2"));
    }
}

#[test]
fn a_node_that_was_killed_catches_up_when_it_returns() {
    let mut layout = Layout::start("catch-up", &[Side::A, Side::A, Side::B]);
    layout.wait_for_leader();
    layout.kill(3);
    let mut client = layout.client_on(Side::A);
    for n in 0..20 {
        client.put(format!("k{n}").as_bytes(), b"v").unwrap();
    }
    layout.restart(3);
    layout.wait_for_value(3, "k19", Some("v"));
    layout.wait_for_value(3, "k0", Some("v"));
}
