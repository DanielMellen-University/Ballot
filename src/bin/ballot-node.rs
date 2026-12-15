//! One Ballot node: Raft and the key-value store behind a TCP port.
//!
//! On start it prints `listening HOST:PORT`, then `advertise HOST:PORT` with
//! the address the other nodes are told to dial, then a line each time its
//! role changes or it takes a snapshot.

use std::collections::BTreeSet;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use ballot::consensus::{Node, Role};
use ballot::net::cli::{
    NODE_HELP, NODE_USAGE, NodeArgs, Peers, StorageKind, advertise_warning, parse_peers,
};
use ballot::net::node::{Event, NetNode, NodeConfig};
use ballot::net::transport::Transport;
use ballot::raft::Raft;
use ballot::storage::{DiskStorage, Storage};
use ballot::types::NodeId;

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    if raw.iter().any(|a| a == "--help" || a == "-h") {
        println!("{NODE_HELP}");
        return ExitCode::SUCCESS;
    }
    if raw.iter().any(|a| a == "--version" || a == "-V") {
        println!("ballot-node {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let args = match NodeArgs::parse(raw) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("ballot-node: {err}");
            eprintln!("{NODE_USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("ballot-node: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: NodeArgs) -> Result<(), String> {
    let mut transport = Transport::bind(args.id, args.listen)
        .map_err(|err| format!("cannot listen on {}: {err}", args.listen))?;
    println!("listening {}", transport.local_addr());
    io::stdout().flush().map_err(|err| err.to_string())?;

    let stop = Arc::new(AtomicBool::new(false));
    let peers = match &args.peers {
        Peers::Listed(peers) => peers.clone(),
        Peers::Stdin => {
            let mut line = String::new();
            io::stdin()
                .lock()
                .read_line(&mut line)
                .map_err(|err| err.to_string())?;
            let list = line
                .trim()
                .strip_prefix("peers ")
                .ok_or("expected a line starting with \"peers \" on standard input")?;
            let peers = parse_peers(list)?;
            // The launcher holds this pipe open. When it closes, the
            // launcher is gone and so is the reason to run.
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut stdin = io::stdin().lock();
                let mut sink = String::new();
                while stdin.read_line(&mut sink).is_ok_and(|n| n > 0) {
                    sink.clear();
                }
                stop.store(true, Ordering::SeqCst);
            });
            peers
        }
    };
    let members: BTreeSet<NodeId> = peers.keys().copied().collect();
    let Some(advertised) = peers.get(&args.id).copied() else {
        return Err(format!("the peer list does not include {}", args.id));
    };
    println!("advertise {advertised}");
    if let Some(warning) = advertise_warning(transport.local_addr(), advertised) {
        eprintln!("ballot-node: warning: {warning}");
    }
    io::stdout().flush().map_err(|err| err.to_string())?;
    for (&id, &addr) in &peers {
        if id != args.id {
            transport
                .add_peer(id, addr)
                .map_err(|err| format!("cannot start sending to {id}: {err}"))?;
        }
    }

    let opened = |err: ballot::storage::StorageError| {
        format!("cannot open {}: {err}", args.data_dir.display())
    };
    match args.storage {
        StorageKind::Disk => {
            let store = DiskStorage::open_with(&args.data_dir, args.durability).map_err(opened)?;
            serve(&args, store, transport, members, &stop)
        }
        #[cfg(feature = "bedrock")]
        StorageKind::Bedrock => {
            let store = ballot::storage::BedrockStorage::open_with(&args.data_dir, args.durability)
                .map_err(opened)?;
            serve(&args, store, transport, members, &stop)
        }
        #[cfg(not(feature = "bedrock"))]
        StorageKind::Bedrock => Err("this build has no Bedrock storage".into()),
    }
}

/// Runs the node on `store` until `stop` is set.
fn serve<S: Storage>(
    args: &NodeArgs,
    store: S,
    transport: Transport,
    members: BTreeSet<NodeId>,
    stop: &AtomicBool,
) -> Result<(), String> {
    let node = Node::open(args.id, store).map_err(|err| err.to_string())?;
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let raft = Raft::from_members(node, members, seed).map_err(|err| err.to_string())?;
    let config = NodeConfig {
        tick: args.tick,
        snapshot_every: args.snapshot_every,
        ..NodeConfig::default()
    };
    let mut node = NetNode::new(raft, transport, config).map_err(|err| err.to_string())?;
    node.run(stop, print_event).map_err(|err| err.to_string())
}

fn print_event(event: Event) {
    match event {
        Event::Role { role, term, leader } => {
            let role = match role {
                Role::Leader => "leader",
                Role::Candidate => "candidate",
                Role::Follower => "follower",
            };
            let leader = leader.map_or_else(|| "none".to_string(), |id| id.to_string());
            println!("role {role} term {term} leader {leader}");
        }
        Event::Snapshot { index } => println!("snapshot {index}"),
    }
    let _ = io::stdout().flush();
}
