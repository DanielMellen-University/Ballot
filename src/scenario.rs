//! A scripted run of a key-value cluster on the simulated network, for
//! `ballot-sim`. Time is counted in ticks, and every choice follows from the
//! seed, so the same options print the same story every time.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::consensus::Role;
use crate::kv::{KvClient, KvCluster};
use crate::log::ClientId;
use crate::types::NodeId;

/// Options for one simulated run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimOptions {
    /// Nodes in the cluster, 3 to 9.
    pub nodes: usize,
    /// Seed for elections and the network.
    pub seed: u64,
    /// Drop, delay and duplicate some messages, and reorder them.
    pub lossy: bool,
    /// Crash the first leader and bring it back.
    pub crash_leader: bool,
    /// Cut one follower off, write, and heal the split.
    pub partition: bool,
}

impl Default for SimOptions {
    fn default() -> Self {
        SimOptions {
            nodes: 3,
            seed: 1,
            lossy: false,
            crash_leader: true,
            partition: true,
        }
    }
}

/// Ticks a client request may take before the run gives up on it.
const PATIENCE: u64 = 3000;

/// Ticks to wait for a new leader after a crash before bringing the crashed
/// node back to break a split vote.
const STALL_TICKS: u64 = 400;

/// Runs the scenario and returns its transcript. Fails with a message when
/// the cluster does not elect a leader or answer in time, or when nodes
/// disagree at the end.
pub fn simulate(opts: &SimOptions) -> Result<String, String> {
    let mut run = Run::new(opts);
    run.line(&format!(
        "ballot simulation: {} nodes, seed {}{}",
        opts.nodes,
        opts.seed,
        if opts.lossy {
            ", lossy network"
        } else {
            ", reliable network"
        }
    ));
    if opts.lossy {
        let net = run.cluster.net_mut();
        net.set_drop_per_thousand(50);
        net.set_duplicate_per_thousand(50);
        assert!(net.set_delay_range(0, 2));
        net.set_reorder_same_tick(true);
    }

    run.line("");
    run.line("== elect a leader");
    run.wait_leader()?;
    run.status();

    run.line("");
    run.line("== write three keys and read them back");
    run.put("greeting", "hello")?;
    run.put("color", "blue")?;
    run.put("count", "3")?;
    run.get("greeting")?;
    run.get("missing")?;
    run.status();

    if opts.crash_leader {
        run.line("");
        run.line("== crash the leader");
        let leader = run.leader()?;
        run.cluster.crash(leader);
        run.line(&format!("tick {}: crashed {leader}", run.ticks));
        run.wait_new_leader(leader)?;
        run.status();
        run.put("after-crash", "still here")?;
        run.get("greeting")?;

        if !run.restarted_early {
            run.line("");
            run.line(&format!("== restart {leader}"));
            run.cluster.restart(leader);
            run.line(&format!("tick {}: restarted {leader}", run.ticks));
        }
        run.settle(60);
        run.status();
    }

    if opts.partition && opts.nodes >= 3 {
        run.line("");
        run.line("== cut one follower off from the rest");
        let leader = run.leader()?;
        let ids = run.cluster.ids();
        let cut = *ids.iter().find(|&&id| id != leader).expect("a follower");
        let rest: Vec<NodeId> = ids.iter().copied().filter(|&id| id != cut).collect();
        run.cluster.net_mut().set_partition(&[cut], &rest, true);
        run.line(&format!(
            "tick {}: {cut} is cut off from {}",
            run.ticks,
            join(&rest)
        ));
        run.put("during-split", "written")?;
        run.settle(20);
        run.status();

        run.line("");
        run.line("== heal the split");
        run.cluster.net_mut().set_partition(&ids, &ids, false);
        run.line(&format!("tick {}: all links restored", run.ticks));
        run.settle(80);
        run.status();
    }

    run.line("");
    run.line("== delete a key");
    run.delete("color")?;
    run.get("color")?;
    run.settle(40);

    run.line("");
    run.line("== final state");
    run.status();
    let agree = run.check_agreement()?;
    run.line(&agree);
    run.line(&format!(
        "done: {} ticks, {} client requests",
        run.ticks, run.requests
    ));
    Ok(run.out)
}

struct Run {
    cluster: KvCluster,
    client: KvClient,
    ticks: u64,
    requests: u64,
    /// The crashed leader was brought back early to break a split vote.
    restarted_early: bool,
    out: String,
    seen: BTreeMap<NodeId, (Role, u64)>,
}

impl Run {
    fn new(opts: &SimOptions) -> Run {
        let cluster = KvCluster::new(opts.nodes, opts.seed);
        let client = KvClient::new(ClientId::new(1), cluster.ids());
        Run {
            cluster,
            client,
            ticks: 0,
            requests: 0,
            restarted_early: false,
            out: String::new(),
            seen: BTreeMap::new(),
        }
    }

    fn line(&mut self, text: &str) {
        self.out.push_str(text);
        self.out.push('\n');
    }

    fn tick(&mut self) {
        self.cluster.tick();
        self.ticks += 1;
        self.note_roles();
    }

    /// Prints a line whenever a node changes role or term.
    fn note_roles(&mut self) {
        let mut changes = Vec::new();
        for node in self.cluster.raft().nodes() {
            let id = node.id();
            if self.cluster.is_down(id) {
                continue;
            }
            let now = (node.role(), node.term().get());
            let before = self.seen.insert(id, now);
            if before == Some(now) {
                continue;
            }
            let text = match now.0 {
                Role::Leader => format!("{id} became leader of term {}", now.1),
                Role::Candidate => format!("{id} started an election for term {}", now.1),
                Role::Follower => match before {
                    Some((Role::Leader, _)) => {
                        format!("{id} stepped down, now a follower in term {}", now.1)
                    }
                    _ if before.is_none() => continue,
                    _ => format!("{id} is a follower in term {}", now.1),
                },
            };
            changes.push(text);
        }
        for text in changes {
            let ticks = self.ticks;
            self.line(&format!("tick {ticks}: {text}"));
        }
    }

    fn settle(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.tick();
        }
    }

    /// The current leader, waiting for one if an election is under way.
    fn leader(&mut self) -> Result<NodeId, String> {
        self.wait_leader()
    }

    fn wait_leader(&mut self) -> Result<NodeId, String> {
        for _ in 0..PATIENCE {
            if let Some(leader) = self.cluster.leader() {
                return Ok(leader);
            }
            self.tick();
        }
        Err(format!("no leader after {} ticks", self.ticks))
    }

    fn wait_new_leader(&mut self, old: NodeId) -> Result<NodeId, String> {
        if let Some(leader) = self.wait_other_leader(old, STALL_TICKS) {
            return Ok(leader);
        }
        // With a lossy network the remaining nodes can keep splitting the
        // vote. Bringing the crashed node back gives them a third voter.
        let ticks = self.ticks;
        self.line(&format!(
            "tick {ticks}: no new leader after {STALL_TICKS} ticks, bringing {old} back"
        ));
        self.cluster.restart(old);
        self.restarted_early = true;
        if let Some(leader) = self.wait_other_leader(old, PATIENCE) {
            return Ok(leader);
        }
        self.wait_leader()
    }

    fn wait_other_leader(&mut self, old: NodeId, limit: u64) -> Option<NodeId> {
        for _ in 0..limit {
            if let Some(leader) = self.cluster.leader()
                && leader != old
            {
                return Some(leader);
            }
            self.tick();
        }
        None
    }

    fn put(&mut self, key: &str, value: &str) -> Result<(), String> {
        self.requests += 1;
        self.client.begin(crate::log::ClientOp::Put {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        });
        let answer = self.finish(&format!("put {key} {value}"))?;
        let ticks = self.ticks;
        match answer {
            Some(old) => self.line(&format!(
                "tick {ticks}: put {key} {value} (replaced {})",
                show(&old)
            )),
            None => self.line(&format!("tick {ticks}: put {key} {value}")),
        }
        Ok(())
    }

    fn get(&mut self, key: &str) -> Result<(), String> {
        self.requests += 1;
        self.client.begin(crate::log::ClientOp::Get {
            key: key.as_bytes().to_vec(),
        });
        let answer = self.finish(&format!("get {key}"))?;
        let ticks = self.ticks;
        let value = answer.map_or("(nil)".to_string(), |v| show(&v));
        self.line(&format!("tick {ticks}: get {key} = {value}"));
        Ok(())
    }

    fn delete(&mut self, key: &str) -> Result<(), String> {
        self.requests += 1;
        self.client.begin(crate::log::ClientOp::Delete {
            key: key.as_bytes().to_vec(),
        });
        let answer = self.finish(&format!("del {key}"))?;
        let ticks = self.ticks;
        match answer {
            Some(old) => self.line(&format!("tick {ticks}: del {key} (removed {})", show(&old))),
            None => self.line(&format!("tick {ticks}: del {key} (no such key)")),
        }
        Ok(())
    }

    /// Steps the client and the cluster until the request answers.
    fn finish(&mut self, what: &str) -> Result<Option<Vec<u8>>, String> {
        for _ in 0..PATIENCE {
            if let Some(answer) = self.client.step(&mut self.cluster) {
                return Ok(answer);
            }
            self.tick();
        }
        Err(format!("{what} got no answer after {} ticks", self.ticks))
    }

    fn status(&mut self) {
        let mut text = String::new();
        for node in self.cluster.raft().nodes() {
            let id = node.id();
            let keys = self.cluster.store(id).map_or(0, |s| s.len());
            if !text.is_empty() {
                text.push_str(" | ");
            }
            if self.cluster.is_down(id) {
                let _ = write!(text, "{id} down");
                continue;
            }
            let role = match node.role() {
                Role::Leader => "leader",
                Role::Candidate => "candidate",
                Role::Follower => "follower",
            };
            let _ = write!(
                text,
                "{id} {role} term {} commit {} keys {keys}",
                node.term(),
                node.commit_index()
            );
        }
        self.line(&format!("  {text}"));
    }

    /// Every live node holds the same keys and values.
    fn check_agreement(&mut self) -> Result<String, String> {
        let mut first: Option<(NodeId, Pairs)> = None;
        let mut count = 0;
        for id in self.cluster.ids() {
            if self.cluster.is_down(id) {
                continue;
            }
            let pairs: Vec<(Vec<u8>, Vec<u8>)> = self
                .cluster
                .store(id)
                .map(|s| {
                    s.pairs()
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            count += 1;
            match &first {
                None => first = Some((id, pairs)),
                Some((other, theirs)) if *theirs != pairs => {
                    return Err(format!("{id} and {other} hold different data"));
                }
                Some(_) => {}
            }
        }
        let (_, pairs) = first.ok_or("no live nodes")?;
        let listing: Vec<String> = pairs
            .iter()
            .map(|(k, v)| format!("{}={}", show(k), show(v)))
            .collect();
        Ok(format!(
            "all {count} nodes agree on {} keys: {}",
            pairs.len(),
            listing.join(" ")
        ))
    }
}

/// Keys and values held by one node.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn join(ids: &[NodeId]) -> String {
    ids.iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_replays_the_same_transcript() {
        let opts = SimOptions {
            seed: 11,
            ..SimOptions::default()
        };
        assert_eq!(simulate(&opts), simulate(&opts));
    }

    #[test]
    fn every_size_and_network_ends_with_all_nodes_agreeing() {
        for nodes in [3, 5, 9] {
            for lossy in [false, true] {
                for seed in 0..12 {
                    let opts = SimOptions {
                        nodes,
                        seed,
                        lossy,
                        ..SimOptions::default()
                    };
                    let story =
                        simulate(&opts).unwrap_or_else(|e| panic!("{nodes} {seed} {lossy}: {e}"));
                    let agree = format!("all {nodes} nodes agree on 4 keys");
                    assert!(story.contains(&agree), "{story}");
                }
            }
        }
    }

    #[test]
    fn skipping_faults_leaves_them_out_of_the_story() {
        let opts = SimOptions {
            crash_leader: false,
            partition: false,
            ..SimOptions::default()
        };
        let story = simulate(&opts).unwrap();
        assert!(!story.contains("crashed"));
        assert!(!story.contains("cut off"));
        assert!(story.contains("all 3 nodes agree on 2 keys: count=3 greeting=hello"));
    }

    #[test]
    fn the_default_options_are_three_reliable_nodes_with_every_fault() {
        let opts = SimOptions::default();
        assert_eq!((opts.nodes, opts.seed, opts.lossy), (3, 1, false));
        assert!(opts.crash_leader && opts.partition);
    }
}
