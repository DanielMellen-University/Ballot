//! Command-line arguments for the node and client programs.
//!
//! Parsing lives here, away from the programs, so it can be tested.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::time::Duration;

use crate::log::ClientId;
use crate::storage::Durability;
use crate::types::NodeId;

/// Where a node learns its peers' addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Peers {
    /// Given up front, every node in the cluster including this one.
    Listed(BTreeMap<NodeId, SocketAddr>),
    /// One line on standard input after the node starts, as `peers
    /// 1=host:port,2=host:port`. This lets a launcher start every node on
    /// port zero, collect the ports they picked and then tell them to each
    /// other.
    Stdin,
}

/// Where a node keeps its term, vote, log and snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageKind {
    /// Ballot's own files, see [`crate::storage::DiskStorage`].
    #[default]
    Disk,
    /// Bedrock's raft log. Needs the `bedrock` feature.
    Bedrock,
}

impl StorageKind {
    fn parse(text: &str) -> Result<Self, String> {
        match text {
            "disk" => Ok(Self::Disk),
            "bedrock" if cfg!(feature = "bedrock") => Ok(Self::Bedrock),
            "bedrock" => {
                Err("this build has no Bedrock storage, build with --features bedrock".into())
            }
            other => Err(format!("--storage is disk or bedrock, got {other:?}")),
        }
    }
}

/// What `ballot-node` was asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeArgs {
    pub id: NodeId,
    pub listen: SocketAddr,
    pub data_dir: PathBuf,
    pub peers: Peers,
    pub tick: Duration,
    /// Entries between snapshots, or `None` for never.
    pub snapshot_every: Option<u64>,
    pub durability: Durability,
    pub storage: StorageKind,
}

/// The help text for `ballot-node`, printed by `--help` and `-h`.
pub const NODE_HELP: &str = "\
ballot-node: run one Ballot node, a Raft replica with a key-value store

usage:
  ballot-node --id N --data-dir DIR PEERS [OPTIONS]

peers (give one):
  --peers LIST       every node including this one, as 1=HOST:PORT,2=HOST:PORT,...
  --cluster FILE     the same list in a file, one ID=HOST:PORT per line
  --peers-stdin      one line `peers LIST` on standard input after start,
                     needs --listen. Closing standard input stops the node

options:
  --id N             this node's id, as listed in the peers
  --data-dir DIR     where this node keeps its term, vote, log and snapshots
  --listen HOST:PORT address to bind (default: every interface, at this
                     node's own port from the peers)
  --tick-ms N        milliseconds per Raft tick (default 20)
  --snapshot-every N take a snapshot every N applied entries, 0 for never
                     (default 1000)
  --buffered         do not sync writes to disk, for tests that kill the
                     process
  --storage KIND     disk (default) or bedrock, which needs a build with
                     --features bedrock
  -h, --help         print this help
  -V, --version      print the version

On start the node prints `listening HOST:PORT` and `advertise HOST:PORT`,
then a line each time its role changes or it takes a snapshot.

exit codes:
  0  stopped
  1  could not start or keep running
  2  the command line is wrong";

/// The usage text for `ballot-node`.
pub const NODE_USAGE: &str = "usage: ballot-node --id N [--listen HOST:PORT] --data-dir DIR \
(--peers 1=HOST:PORT,2=HOST:PORT,... | --cluster FILE | --peers-stdin) \
[--tick-ms 20] [--snapshot-every 1000] [--buffered] [--storage disk|bedrock]";

/// Resolves `text` to one socket address.
pub fn parse_addr(text: &str) -> Result<SocketAddr, String> {
    text.to_socket_addrs()
        .map_err(|err| format!("bad address {text:?}: {err}"))?
        .next()
        .ok_or_else(|| format!("bad address {text:?}: it resolves to nothing"))
}

/// Parses `1=host:port,2=host:port`.
pub fn parse_peers(text: &str) -> Result<BTreeMap<NodeId, SocketAddr>, String> {
    let mut peers = BTreeMap::new();
    for pair in text.split(',').filter(|pair| !pair.is_empty()) {
        let (id, addr) = pair
            .split_once('=')
            .ok_or_else(|| format!("expected ID=ADDRESS, got {pair:?}"))?;
        let id = parse_id(id)?;
        if peers.insert(id, parse_addr(addr)?).is_some() {
            return Err(format!("{id} is listed twice"));
        }
    }
    if peers.is_empty() {
        return Err("the peer list is empty".into());
    }
    Ok(peers)
}

/// Parses a cluster file: one `ID=HOST:PORT` per line, with blank lines and
/// `#` comments ignored. Every machine reads the same file, so it holds the
/// address each node can be reached at, not the address it binds to.
pub fn parse_cluster(text: &str) -> Result<BTreeMap<NodeId, SocketAddr>, String> {
    let mut peers = BTreeMap::new();
    for (number, line) in text.lines().enumerate() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let (id, addr) = line
            .split_once('=')
            .ok_or_else(|| format!("line {}: expected ID=ADDRESS, got {line:?}", number + 1))?;
        let id = parse_id(id.trim()).map_err(|err| format!("line {}: {err}", number + 1))?;
        let addr = parse_addr(addr.trim()).map_err(|err| format!("line {}: {err}", number + 1))?;
        if peers.insert(id, addr).is_some() {
            return Err(format!("line {}: {id} is listed twice", number + 1));
        }
    }
    if peers.is_empty() {
        return Err("the cluster file lists no nodes".into());
    }
    Ok(peers)
}

/// A warning when other nodes would dial a port this node does not listen on,
/// or an address that is only this machine while the others are not.
pub fn advertise_warning(bound: SocketAddr, advertised: SocketAddr) -> Option<String> {
    if bound.port() != advertised.port() {
        return Some(format!(
            "listening on port {} but the peer list tells the others to dial port {}",
            bound.port(),
            advertised.port()
        ));
    }
    if !bound.ip().is_unspecified() && bound.ip() != advertised.ip() {
        return Some(format!(
            "listening on {} but the peer list tells the others to dial {}",
            bound.ip(),
            advertised.ip()
        ));
    }
    None
}

fn read_cluster(path: &str) -> Result<BTreeMap<NodeId, SocketAddr>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| format!("cannot read the cluster file {path}: {err}"))?;
    parse_cluster(&text).map_err(|err| format!("{path}: {err}"))
}

fn parse_id(text: &str) -> Result<NodeId, String> {
    match text.parse::<u64>() {
        Ok(0) | Err(_) => Err(format!("node ids are numbers from 1, got {text:?}")),
        Ok(n) => Ok(NodeId::new(n)),
    }
}

fn parse_number(flag: &str, text: &str) -> Result<u64, String> {
    text.parse()
        .map_err(|_| format!("{flag} needs a number, got {text:?}"))
}

impl NodeArgs {
    /// Parses the arguments after the program name.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut id = None;
        let mut listen = None;
        let mut data_dir = None;
        let mut peers = None;
        let mut tick = Duration::from_millis(20);
        let mut snapshot_every = Some(1000);
        let mut durability = Durability::Fsync;
        let mut storage = StorageKind::Disk;
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
            match flag.as_str() {
                "--id" => id = Some(parse_id(&value("--id")?)?),
                "--listen" => listen = Some(parse_addr(&value("--listen")?)?),
                "--data-dir" => data_dir = Some(PathBuf::from(value("--data-dir")?)),
                "--peers" => peers = Some(Peers::Listed(parse_peers(&value("--peers")?)?)),
                "--cluster" => peers = Some(Peers::Listed(read_cluster(&value("--cluster")?)?)),
                "--peers-stdin" => peers = Some(Peers::Stdin),
                "--tick-ms" => {
                    let ms = parse_number("--tick-ms", &value("--tick-ms")?)?;
                    if ms == 0 {
                        return Err("--tick-ms must be at least 1".into());
                    }
                    tick = Duration::from_millis(ms);
                }
                "--snapshot-every" => {
                    let n = parse_number("--snapshot-every", &value("--snapshot-every")?)?;
                    snapshot_every = (n > 0).then_some(n);
                }
                "--buffered" => durability = Durability::Buffered,
                "--storage" => storage = StorageKind::parse(&value("--storage")?)?,
                other => return Err(format!("unknown argument {other:?}")),
            }
        }
        let id = id.ok_or("--id is required")?;
        let peers = peers.ok_or("--peers, --cluster or --peers-stdin is required")?;
        if let Peers::Listed(list) = &peers
            && !list.contains_key(&id)
        {
            return Err(format!("the peer list must include this node, {id}"));
        }
        let listen = match (listen, &peers) {
            (Some(listen), _) => listen,
            (None, Peers::Listed(list)) => {
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, list[&id].port()))
            }
            (None, Peers::Stdin) => return Err("--listen is required with --peers-stdin".into()),
        };
        Ok(Self {
            id,
            listen,
            data_dir: data_dir.ok_or("--data-dir is required")?,
            peers,
            tick,
            snapshot_every,
            durability,
            storage,
        })
    }
}

/// The help text for `ballot-client`, printed by `--help` and `-h`.
pub const CLIENT_HELP: &str = "\
ballot-client: read and write a Ballot cluster over TCP

usage:
  ballot-client (--nodes LIST | --cluster FILE) [OPTIONS] COMMAND

nodes:
  --nodes LIST       every node, as 1=HOST:PORT,2=HOST:PORT,...
  --cluster FILE     the same list in a file, one ID=HOST:PORT per line

options:
  --client-id N      client id for retry deduplication (default: new each run)
  --timeout-secs N   give up on a request after N seconds (default 15)
  -h, --help         print this help
  -V, --version      print the version

commands:
  put KEY VALUE      store VALUE under KEY
  get KEY            read KEY through the leader
  del KEY            remove KEY
  local-get NODE KEY read KEY from one node's own copy, which may lag
  shell              read commands from standard input, one per line

A key or value that starts with a dash goes after `--`.
KEY and VALUE are text. A value with spaces goes in quotes.

exit codes:
  0  done
  1  no node answered in time, or a node sent a bad reply
  2  the command line is wrong
  3  the key does not exist (get and local-get print (nil))

The client starts with the first node and follows the leader when a node
points it there. A request that times out may still commit later.";

/// The usage text for `ballot-client`.
pub const CLIENT_USAGE: &str = "usage: ballot-client (--nodes 1=HOST:PORT,2=HOST:PORT,... | --cluster FILE) \
[--client-id N] [--timeout-secs 15] (put KEY VALUE | get KEY | del KEY | local-get NODE KEY | shell)";

/// One thing `ballot-client` can do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientCommand {
    Put {
        key: String,
        value: String,
    },
    Get {
        key: String,
    },
    Delete {
        key: String,
    },
    /// Reads from one node's own state, which may lag the leader.
    LocalGet {
        node: NodeId,
        key: String,
    },
    /// Reads commands from standard input until the end of input.
    Shell,
}

/// Reads a command and its arguments, such as `["put", "k", "v"]`.
pub fn parse_command(words: &[String]) -> Result<ClientCommand, String> {
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    Ok(match words[..] {
        ["put", key, value] => ClientCommand::Put {
            key: key.into(),
            value: value.into(),
        },
        ["get", key] => ClientCommand::Get { key: key.into() },
        ["del", key] => ClientCommand::Delete { key: key.into() },
        ["local-get", node, key] => ClientCommand::LocalGet {
            node: parse_id(node)?,
            key: key.into(),
        },
        ["shell"] => ClientCommand::Shell,
        [] => return Err("a command is required".into()),
        [name, ..] => return Err(command_error(name, words.len() - 1)),
    })
}

/// Why a command with `given` arguments after its name could not be read.
fn command_error(name: &str, given: usize) -> String {
    let usage = match name {
        "put" => "put KEY VALUE",
        "get" => "get KEY",
        "del" => "del KEY",
        "local-get" => "local-get NODE KEY",
        "shell" => "shell",
        _ => return format!("unknown command {name:?}"),
    };
    let word = if given == 1 { "argument" } else { "arguments" };
    format!("{name} is {usage}, got {given} {word}")
}

/// What `ballot-client` was asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientArgs {
    pub nodes: Vec<(NodeId, SocketAddr)>,
    /// The client id to use, or `None` to make up one from the clock.
    pub client_id: Option<ClientId>,
    pub deadline: Duration,
    pub command: ClientCommand,
}

impl ClientArgs {
    /// Parses the arguments after the program name.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut nodes = None;
        let mut client_id = None;
        let mut deadline = Duration::from_secs(15);
        let mut rest = Vec::new();
        let args: Vec<String> = args.into_iter().collect();
        let has = |flag: &str| args.iter().any(|a| a == flag);
        if has("--nodes") && has("--cluster") {
            return Err("give --nodes or --cluster, not both".into());
        }
        let mut args = args.into_iter();
        let mut literal = false;
        while let Some(arg) = args.next() {
            let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
            if literal {
                rest.push(arg);
                continue;
            }
            match arg.as_str() {
                "--" => literal = true,
                "--nodes" => {
                    nodes = Some(
                        parse_peers(&value("--nodes")?)?
                            .into_iter()
                            .collect::<Vec<_>>(),
                    );
                }
                "--cluster" => {
                    nodes = Some(read_cluster(&value("--cluster")?)?.into_iter().collect());
                }
                "--client-id" => {
                    let n = parse_number("--client-id", &value("--client-id")?)?;
                    client_id = Some(ClientId::new(n));
                }
                "--timeout-secs" => {
                    let n = parse_number("--timeout-secs", &value("--timeout-secs")?)?;
                    if n == 0 {
                        return Err("--timeout-secs must be at least 1".into());
                    }
                    deadline = Duration::from_secs(n);
                }
                flag if flag.starts_with("--") => return Err(format!("unknown argument {flag:?}")),
                _ => rest.push(arg),
            }
        }
        let command = parse_command(&rest)?;
        Ok(Self {
            nodes: nodes.ok_or("--nodes or --cluster is required")?,
            client_id,
            deadline,
            command,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Vec<String> {
        text.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn a_cluster_file_lists_one_node_per_line() {
        let text = "# demo\n1=10.0.0.1:7001\n\n2 = 10.0.0.1:7002  # second\n3=10.0.0.2:7003\n";
        let peers = parse_cluster(text).unwrap();
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[&NodeId::new(2)].to_string(), "10.0.0.1:7002");
        assert_eq!(peers[&NodeId::new(3)].ip().to_string(), "10.0.0.2");
    }

    #[test]
    fn a_bad_cluster_file_names_the_line() {
        assert!(parse_cluster("").unwrap_err().contains("no nodes"));
        assert!(
            parse_cluster("1=10.0.0.1:7001\nnonsense")
                .unwrap_err()
                .starts_with("line 2")
        );
        assert!(
            parse_cluster("0=10.0.0.1:7001")
                .unwrap_err()
                .starts_with("line 1")
        );
        assert!(
            parse_cluster("1=10.0.0.1:7001\n1=10.0.0.2:7001")
                .unwrap_err()
                .contains("twice")
        );
    }

    #[test]
    fn a_cluster_file_stands_in_for_a_peer_list() {
        let path = std::env::temp_dir().join(format!("ballot-cli-{}.conf", std::process::id()));
        std::fs::write(&path, "1=127.0.0.1:7001\n2=127.0.0.2:7002\n").unwrap();
        let line = format!(
            "--id 2 --listen 0.0.0.0:7002 --data-dir d --cluster {}",
            path.display()
        );
        let parsed = NodeArgs::parse(args(&line)).unwrap();
        let Peers::Listed(peers) = parsed.peers else {
            panic!("expected a list");
        };
        assert_eq!(peers[&NodeId::new(2)].to_string(), "127.0.0.2:7002");
        let missing = NodeArgs::parse(args(
            "--id 1 --listen 0.0.0.0:1 --data-dir d --cluster /no/such",
        ));
        assert!(
            missing
                .unwrap_err()
                .contains("cannot read the cluster file")
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn the_storage_backend_is_chosen_by_name() {
        let line = "--id 1 --listen 127.0.0.1:0 --data-dir d --peers-stdin";
        let parsed = NodeArgs::parse(args(line)).unwrap();
        assert_eq!(parsed.storage, StorageKind::Disk);
        let parsed = NodeArgs::parse(args(&format!("{line} --storage disk"))).unwrap();
        assert_eq!(parsed.storage, StorageKind::Disk);
        let err = NodeArgs::parse(args(&format!("{line} --storage sqlite"))).unwrap_err();
        assert!(err.contains("disk or bedrock"));
        let bedrock = NodeArgs::parse(args(&format!("{line} --storage bedrock")));
        if cfg!(feature = "bedrock") {
            assert_eq!(bedrock.unwrap().storage, StorageKind::Bedrock);
        } else {
            assert!(bedrock.unwrap_err().contains("--features bedrock"));
        }
    }

    #[test]
    fn a_node_listens_on_every_interface_when_no_address_is_given() {
        let line = "--id 2 --data-dir d --peers 1=10.0.0.1:7001,2=10.0.0.2:7002";
        let parsed = NodeArgs::parse(args(line)).unwrap();
        assert_eq!(parsed.listen.to_string(), "0.0.0.0:7002");
        let err = NodeArgs::parse(args("--id 1 --data-dir d --peers-stdin")).unwrap_err();
        assert!(err.contains("--listen is required"));
    }

    #[test]
    fn a_mismatch_between_bound_and_advertised_addresses_is_reported() {
        let addr = |text: &str| text.parse::<SocketAddr>().unwrap();
        assert_eq!(
            advertise_warning(addr("0.0.0.0:7001"), addr("10.0.0.1:7001")),
            None
        );
        assert_eq!(
            advertise_warning(addr("10.0.0.1:7001"), addr("10.0.0.1:7001")),
            None
        );
        let port = advertise_warning(addr("0.0.0.0:7001"), addr("10.0.0.1:7002")).unwrap();
        assert!(port.contains("7001") && port.contains("7002"));
        let ip = advertise_warning(addr("127.0.0.1:7001"), addr("10.0.0.1:7001")).unwrap();
        assert!(ip.contains("127.0.0.1") && ip.contains("10.0.0.1"));
    }

    #[test]
    fn a_full_command_line_parses() {
        let parsed = NodeArgs::parse(args(
            "--id 2 --listen 127.0.0.1:7002 --data-dir /tmp/n2 \
             --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
             --tick-ms 50 --snapshot-every 0 --buffered",
        ))
        .unwrap();
        assert_eq!(parsed.id, NodeId::new(2));
        assert_eq!(parsed.listen.port(), 7002);
        assert_eq!(parsed.data_dir, PathBuf::from("/tmp/n2"));
        assert_eq!(parsed.tick, Duration::from_millis(50));
        assert_eq!(parsed.snapshot_every, None);
        assert_eq!(parsed.durability, Durability::Buffered);
        let Peers::Listed(peers) = parsed.peers else {
            panic!("expected a list");
        };
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[&NodeId::new(3)].port(), 7003);
    }

    #[test]
    fn defaults_apply_and_stdin_peers_are_accepted() {
        let parsed = NodeArgs::parse(args(
            "--id 1 --listen 127.0.0.1:0 --data-dir d --peers-stdin",
        ))
        .unwrap();
        assert_eq!(parsed.peers, Peers::Stdin);
        assert_eq!(parsed.tick, Duration::from_millis(20));
        assert_eq!(parsed.snapshot_every, Some(1000));
        assert_eq!(parsed.durability, Durability::Fsync);
    }

    #[test]
    fn bad_arguments_name_the_problem() {
        let base = "--id 1 --listen 127.0.0.1:0 --data-dir d";
        let with = |extra: &str| format!("{base} {extra}");
        let cases = [
            (
                "--listen 127.0.0.1:0 --data-dir d --peers-stdin".to_string(),
                "--id is required",
            ),
            (
                base.to_string(),
                "--peers, --cluster or --peers-stdin is required",
            ),
            (with("--peers 2=127.0.0.1:1"), "must include this node"),
            (with("--peers-stdin --tick-ms 0"), "at least 1"),
            (with("--peers-stdin --tick-ms x"), "needs a number"),
            (with("--peers-stdin --wat"), "unknown argument"),
            (with("--peers-stdin --snapshot-every"), "needs a value"),
            (
                "--id 0 --listen 127.0.0.1:0 --data-dir d --peers-stdin".to_string(),
                "node ids are numbers",
            ),
        ];
        for (line, want) in cases {
            let err = NodeArgs::parse(args(&line)).unwrap_err();
            assert!(err.contains(want), "{line:?} gave {err:?}");
        }
    }

    #[test]
    fn peer_lists_reject_duplicates_and_junk() {
        assert!(
            parse_peers("1=127.0.0.1:1,1=127.0.0.1:2")
                .unwrap_err()
                .contains("twice")
        );
        assert!(parse_peers("1").unwrap_err().contains("ID=ADDRESS"));
        assert!(parse_peers("a=127.0.0.1:1").is_err());
        assert!(parse_peers("1=nowhere").is_err());
        assert!(parse_peers("").is_err());
    }

    fn client(line: &str) -> Result<ClientArgs, String> {
        ClientArgs::parse(args(line))
    }

    #[test]
    fn a_client_reads_its_nodes_from_a_cluster_file() {
        let path = std::env::temp_dir().join(format!("ballot-client-{}.conf", std::process::id()));
        std::fs::write(&path, "1=10.0.0.1:7001\n2=10.0.0.2:7002\n").unwrap();
        let parsed = client(&format!("--cluster {} get color", path.display())).unwrap();
        assert_eq!(parsed.nodes.len(), 2);
        assert_eq!(parsed.nodes[1].1.to_string(), "10.0.0.2:7002");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn shell_parses_and_takes_no_arguments() {
        let nodes = "--nodes 1=127.0.0.1:7001";
        assert_eq!(
            client(&format!("{nodes} shell")).unwrap().command,
            ClientCommand::Shell
        );
        let err = client(&format!("{nodes} shell now")).unwrap_err();
        assert!(err.contains("shell is shell, got 1 argument"), "{err}");
        assert!(CLIENT_HELP.contains("shell"));
        assert!(CLIENT_USAGE.contains("shell"));
    }

    #[test]
    fn a_double_dash_ends_the_options() {
        let nodes = "--nodes 1=127.0.0.1:7001";
        let parsed = client(&format!("{nodes} get -- --help")).unwrap();
        assert_eq!(
            parsed.command,
            ClientCommand::Get {
                key: "--help".into()
            }
        );
        let parsed = client(&format!("{nodes} put -- -- -V")).unwrap();
        assert_eq!(
            parsed.command,
            ClientCommand::Put {
                key: "--".into(),
                value: "-V".into()
            }
        );
        assert!(client(&format!("{nodes} -- --wat get k")).is_err());
    }

    #[test]
    fn both_node_sources_are_refused() {
        for line in [
            "--cluster x --nodes 1=127.0.0.1:1 get k",
            "--nodes 1=127.0.0.1:1 --cluster x get k",
        ] {
            let e = client(line).unwrap_err();
            assert!(e.contains("not both"), "{line}: {e}");
        }
    }

    #[test]
    fn every_client_command_parses() {
        let nodes = "--nodes 1=127.0.0.1:7001,2=127.0.0.1:7002";
        let parsed = client(&format!(
            "{nodes} --client-id 9 --timeout-secs 3 put color blue"
        ))
        .unwrap();
        assert_eq!(parsed.nodes.len(), 2);
        assert_eq!(parsed.client_id, Some(ClientId::new(9)));
        assert_eq!(parsed.deadline, Duration::from_secs(3));
        assert_eq!(
            parsed.command,
            ClientCommand::Put {
                key: "color".into(),
                value: "blue".into()
            }
        );
        assert_eq!(
            client(&format!("get color --nodes {}", &nodes[8..]))
                .unwrap()
                .command,
            ClientCommand::Get {
                key: "color".into()
            }
        );
        assert_eq!(
            client(&format!("{nodes} del color")).unwrap().command,
            ClientCommand::Delete {
                key: "color".into()
            }
        );
        assert_eq!(
            client(&format!("{nodes} local-get 2 color"))
                .unwrap()
                .command,
            ClientCommand::LocalGet {
                node: NodeId::new(2),
                key: "color".into()
            }
        );
    }

    #[test]
    fn bad_client_lines_name_the_problem() {
        let nodes = "--nodes 1=127.0.0.1:7001";
        for (line, want) in [
            ("get k".to_string(), "--nodes or --cluster is required"),
            (nodes.to_string(), "a command is required"),
            (
                format!("{nodes} put k"),
                "put is put KEY VALUE, got 1 argument",
            ),
            (format!("{nodes} frob k"), "unknown command"),
            (
                format!("{nodes} get a b"),
                "get is get KEY, got 2 arguments",
            ),
            (format!("{nodes} --wat get k"), "unknown argument"),
            (
                format!("{nodes} --timeout-secs soon get k"),
                "needs a number",
            ),
            (format!("{nodes} local-get zero k"), "node ids are numbers"),
            (format!("{nodes} --timeout-secs 0 get k"), "at least 1"),
            (
                format!("{nodes} --cluster missing.conf get k"),
                "give --nodes or --cluster, not both",
            ),
        ] {
            let err = client(&line).unwrap_err();
            assert!(err.contains(want), "{line:?} gave {err:?}");
        }
    }
}
