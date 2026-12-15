//! One cluster under chaos: the faults a run can inject and the safety
//! check after every tick.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

use ballot::{
    log::Command,
    raft::{ChangeError, RaftCluster},
    storage::{Snapshot, SnapshotMeta},
    types::{LogIndex, NodeId},
};

use crate::backend::Backend;
use crate::checker::{Checker, Violation};
use crate::rng::Rng;
use crate::view::NodeView;

/// The most recent fault lines a failure report shows.
const TRACE_LEN: usize = 60;

/// Reading every log costs time proportional to its length, so a tick does
/// it only this often, after a fault, or when a new leader needs checking.
/// The cheap rules (leaders, terms, votes) run on every tick.
const FULL_CHECK_EVERY: u64 = 8;

/// Network conditions applied to every message sent from now on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Weather {
    pub drop_per_thousand: u16,
    pub duplicate_per_thousand: u16,
    pub delay_max: u32,
    pub reorder: bool,
}

impl Weather {
    pub const CLEAR: Weather = Weather {
        drop_per_thousand: 0,
        duplicate_per_thousand: 0,
        delay_max: 0,
        reorder: false,
    };
}

/// One thing the chaos run does to the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// Cut one node off from everyone, both ways.
    Isolate(NodeId),
    /// Cut these nodes off from all the others.
    Split(Vec<NodeId>),
    /// Block one direction of one link.
    CutOneWay {
        from: NodeId,
        to: NodeId,
    },
    /// Restore every link.
    Heal,
    Weather(Weather),
    Crash(NodeId),
    Restart(NodeId),
    /// Crash and restart at once, as if the process was killed and started.
    Bounce(NodeId),
    /// A client write sent to one node, leader or not.
    Write {
        to: NodeId,
    },
    /// Add a brand new node to the cluster.
    Join,
    /// Remove a node from the cluster.
    Leave(NodeId),
    /// Fold a node's applied log into a snapshot, up to a random point.
    Compact(NodeId),
}

/// A safety violation, with what is needed to replay and understand it.
#[derive(Debug)]
pub struct Failure {
    pub seed: u64,
    pub backend: &'static str,
    pub tick: u64,
    pub violation: Violation,
    pub trace: Vec<String>,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "seed {} on {} broke a safety rule at tick {}: {}",
            self.seed, self.backend, self.tick, self.violation
        )?;
        writeln!(f, "recent faults:")?;
        for line in &self.trace {
            writeln!(f, "  {line}")?;
        }
        Ok(())
    }
}

/// How much a run did, so tests can tell a busy run from an idle one.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Stats {
    pub ticks: u64,
    pub writes_accepted: u64,
    pub writes_refused: u64,
    pub crashes: u64,
    pub restarts: u64,
    pub partitions: u64,
    pub joins: u64,
    pub leaves: u64,
    pub compactions: u64,
    /// Snapshots a leader sent to a node that had fallen behind them.
    pub snapshots_installed: u64,
}

pub struct World<B: Backend> {
    seed: u64,
    backend: B,
    pub cluster: RaftCluster<B::Store>,
    rng: Rng,
    checker: Checker,
    next_id: u64,
    next_write: u64,
    /// Nodes created by a join that the leader has not yet made members.
    wanting: Vec<NodeId>,
    trace: VecDeque<String>,
    /// Set by a fault, so the next check reads every log.
    after_fault: bool,
    /// Each node's snapshot index as of the last tick.
    snapshot_at: BTreeMap<NodeId, LogIndex>,
    pub stats: Stats,
}

impl<B: Backend> World<B> {
    pub fn new(mut backend: B, size: usize, seed: u64) -> Self {
        let cluster = backend.cluster(size, seed);
        World {
            seed,
            backend,
            cluster,
            rng: Rng::new(seed, 1),
            checker: Checker::default(),
            next_id: size as u64 + 1,
            next_write: 0,
            wanting: Vec::new(),
            trace: VecDeque::new(),
            after_fault: false,
            snapshot_at: BTreeMap::new(),
            stats: Stats::default(),
        }
    }

    pub fn tick(&self) -> u64 {
        self.stats.ticks
    }

    pub fn ids(&self) -> Vec<NodeId> {
        self.cluster.nodes().iter().map(|n| n.id()).collect()
    }

    pub fn note(&mut self, line: String) {
        if self.trace.len() == TRACE_LEN {
            self.trace.pop_front();
        }
        self.trace
            .push_back(format!("t{} {line}", self.stats.ticks));
    }

    /// Advance one tick and check every safety rule.
    pub fn step(&mut self) -> Result<(), Failure> {
        self.cluster.tick();
        self.stats.ticks += 1;
        if self.stats.ticks.is_multiple_of(8) {
            self.retry_joins();
        }
        self.count_installed_snapshots();
        self.check()
    }

    /// A snapshot index that rose without our own compaction came from the
    /// leader.
    fn count_installed_snapshots(&mut self) {
        for node in self.cluster.nodes() {
            let now = node.snapshot_index();
            let before = self.snapshot_at.insert(node.id(), now);
            if before.is_some_and(|b| now > b) {
                self.stats.snapshots_installed += 1;
            }
        }
    }

    pub fn check(&mut self) -> Result<(), Failure> {
        let mut views = self.capture(false);
        let due = self.stats.ticks.is_multiple_of(FULL_CHECK_EVERY)
            || std::mem::take(&mut self.after_fault)
            || views.iter().any(|v| self.checker.needs_full(v));
        if due {
            views = self.capture(true);
        }
        self.checker.observe(&views).map_err(|v| self.failure(v))
    }

    /// Nodes that were added but are not members yet.
    pub fn pending_joins(&self) -> usize {
        self.wanting.len()
    }

    pub fn down(&self) -> Vec<NodeId> {
        self.ids()
            .into_iter()
            .filter(|&n| self.cluster.is_down(n))
            .collect()
    }

    pub fn views(&self) -> Vec<NodeView> {
        self.capture(true)
    }

    fn capture(&self, full: bool) -> Vec<NodeView> {
        self.cluster
            .nodes()
            .iter()
            .map(|n| NodeView::capture(n, !self.cluster.is_down(n.id()), full))
            .collect()
    }

    pub fn failure(&self, violation: Violation) -> Failure {
        Failure {
            seed: self.seed,
            backend: B::NAME,
            tick: self.stats.ticks,
            violation,
            trace: self.trace.iter().cloned().collect(),
        }
    }

    pub fn checker(&self) -> &Checker {
        &self.checker
    }

    pub fn apply(&mut self, event: Event) {
        if !matches!(event, Event::Write { .. }) {
            self.note(format!("{event:?}"));
            self.after_fault = true;
        }
        match event {
            Event::Isolate(id) => {
                let rest: Vec<NodeId> = self.ids().into_iter().filter(|&n| n != id).collect();
                self.cluster.net_mut().set_partition(&[id], &rest, true);
                self.stats.partitions += 1;
            }
            Event::Split(group) => {
                let rest: Vec<NodeId> = self
                    .ids()
                    .into_iter()
                    .filter(|n| !group.contains(n))
                    .collect();
                self.cluster.net_mut().set_partition(&group, &rest, true);
                self.stats.partitions += 1;
            }
            Event::CutOneWay { from, to } => {
                self.cluster.net_mut().set_link_blocked(from, to, true);
                self.stats.partitions += 1;
            }
            Event::Heal => {
                let ids = self.ids();
                self.cluster.net_mut().set_partition(&ids, &ids, false);
            }
            Event::Weather(w) => {
                let net = self.cluster.net_mut();
                assert!(net.set_drop_per_thousand(w.drop_per_thousand));
                assert!(net.set_duplicate_per_thousand(w.duplicate_per_thousand));
                assert!(net.set_delay_range(0, w.delay_max));
                net.set_reorder_same_tick(w.reorder);
            }
            Event::Crash(id) => {
                if !self.cluster.is_down(id) {
                    self.stats.crashes += 1;
                }
                self.cluster.crash(id);
            }
            Event::Restart(id) => {
                if self.cluster.is_down(id) {
                    self.stats.restarts += 1;
                }
                self.cluster.restart(id);
            }
            Event::Bounce(id) => {
                if !self.cluster.is_down(id) {
                    self.stats.crashes += 1;
                    self.stats.restarts += 1;
                    self.cluster.crash(id);
                    self.cluster.restart(id);
                }
            }
            Event::Write { to } => self.write(to),
            Event::Join => self.join(),
            Event::Leave(id) => self.leave(id),
            Event::Compact(id) => self.compact(id),
        }
    }

    fn write(&mut self, to: NodeId) {
        let n = self.next_write;
        self.next_write += 1;
        let command = Command::Put {
            key: n.to_le_bytes().to_vec(),
            value: self.rng.next().to_le_bytes().to_vec(),
        };
        if self.cluster.is_down(to) {
            self.stats.writes_refused += 1;
        } else if self.cluster.propose_to(to, command).is_ok() {
            self.stats.writes_accepted += 1;
        } else {
            self.stats.writes_refused += 1;
        }
    }

    fn join(&mut self) {
        let id = NodeId::new(self.next_id);
        self.next_id += 1;
        let store = self.backend.store(id);
        self.cluster.add_node(id, store).expect("open the new node");
        self.wanting.push(id);
        self.stats.joins += 1;
        self.retry_joins();
    }

    /// Ask the leader to add every new node that is not a member yet. A
    /// refusal because of a busy or missing leader is expected, and the
    /// next retry covers it.
    fn retry_joins(&mut self) {
        let members = self
            .cluster
            .leader()
            .and_then(|l| self.cluster.node(l))
            .map(|l| l.members().clone());
        let Some(members) = members else { return };
        self.wanting.retain(|id| !members.contains(id));
        for id in self.wanting.clone() {
            match self.cluster.add_server(id) {
                Ok(()) | Err(ChangeError::Busy | ChangeError::NotLeader { .. }) => {}
                Err(other) => panic!("could not add {id}: {other}"),
            }
        }
    }

    /// Nodes the current leader counts as members, if there is a leader.
    pub fn members(&self) -> Option<Vec<NodeId>> {
        let leader = self.cluster.leader()?;
        Some(
            self.cluster
                .node(leader)?
                .members()
                .iter()
                .copied()
                .collect(),
        )
    }

    fn leave(&mut self, id: NodeId) {
        match self.cluster.remove_server(id) {
            Ok(()) => self.stats.leaves += 1,
            Err(
                ChangeError::Busy
                | ChangeError::NotLeader { .. }
                | ChangeError::NotMember(_)
                | ChangeError::LastMember,
            ) => {}
            Err(other) => panic!("could not remove {id}: {other}"),
        }
    }

    fn compact(&mut self, id: NodeId) {
        let Some(node) = self.cluster.node_mut(id) else {
            return;
        };
        let (base, last) = (node.snapshot_index().get(), node.last_applied().get());
        if last <= base {
            return;
        }
        let index = LogIndex::new(base + 1 + self.rng.below(last - base));
        let Some(node) = self.cluster.node_mut(id) else {
            return;
        };
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_index: index,
                last_term: node.term_at(index).expect("term of an applied entry"),
            },
            data: Vec::new(),
            members: Vec::new(),
        };
        node.compact(snapshot).expect("compact an applied entry");
        self.snapshot_at.insert(id, index);
        self.stats.compactions += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Memory;

    fn world(seed: u64) -> World<Memory> {
        World::new(Memory, 3, seed)
    }

    fn run(w: &mut World<Memory>, ticks: u64) {
        for _ in 0..ticks {
            w.step().unwrap_or_else(|f| panic!("{f}"));
        }
    }

    #[test]
    fn an_idle_cluster_elects_one_leader_and_passes_every_check() {
        let mut w = world(1);
        run(&mut w, 300);
        assert!(w.cluster.leader().is_some());
        assert!(!w.checker().leaders().is_empty());
        assert_eq!(w.tick(), 300);
    }

    #[test]
    fn writes_crashes_and_partitions_are_counted_and_traced() {
        let mut w = world(2);
        run(&mut w, 200);
        let leader = w.cluster.leader().unwrap();
        let other = w.ids().into_iter().find(|&n| n != leader).unwrap();
        w.apply(Event::Write { to: leader });
        w.apply(Event::Write { to: other });
        w.apply(Event::Isolate(other));
        w.apply(Event::Crash(other));
        w.apply(Event::Crash(other));
        w.apply(Event::Restart(other));
        w.apply(Event::Bounce(leader));
        w.apply(Event::Heal);
        run(&mut w, 300);
        let s = &w.stats;
        assert_eq!((s.writes_accepted, s.writes_refused), (1, 1));
        assert_eq!((s.crashes, s.restarts, s.partitions), (2, 2, 1));
        assert!(w.trace.iter().any(|l| l.contains("Isolate")));
    }

    #[test]
    fn a_join_becomes_a_member_and_a_leave_removes_one() {
        let mut w = world(3);
        run(&mut w, 200);
        w.apply(Event::Join);
        run(&mut w, 400);
        assert_eq!(w.members().unwrap().len(), 4);
        assert!(w.members().unwrap().contains(&NodeId::new(4)));
        w.apply(Event::Leave(NodeId::new(4)));
        run(&mut w, 300);
        assert_eq!(w.members().unwrap().len(), 3);
        assert_eq!((w.stats.joins, w.stats.leaves), (1, 1));
    }

    #[test]
    fn compaction_folds_applied_entries_only() {
        let mut w = world(4);
        run(&mut w, 200);
        let leader = w.cluster.leader().unwrap();
        for _ in 0..10 {
            w.apply(Event::Write { to: leader });
        }
        run(&mut w, 100);
        w.apply(Event::Compact(leader));
        w.apply(Event::Compact(NodeId::new(99)));
        assert_eq!(w.stats.compactions, 1);
        assert!(w.cluster.node(leader).unwrap().snapshot_index() > LogIndex::ZERO);
        run(&mut w, 100);
    }

    #[test]
    fn network_faults_come_and_go_without_breaking_a_rule() {
        let mut w = world(5);
        run(&mut w, 200);
        let ids = w.ids();
        w.apply(Event::Weather(Weather {
            drop_per_thousand: 200,
            duplicate_per_thousand: 300,
            delay_max: 4,
            reorder: true,
        }));
        w.apply(Event::Split(vec![ids[0]]));
        w.apply(Event::CutOneWay {
            from: ids[1],
            to: ids[2],
        });
        for _ in 0..5 {
            let leader = w.cluster.leader().unwrap_or(ids[0]);
            w.apply(Event::Write { to: leader });
            run(&mut w, 40);
        }
        w.apply(Event::Heal);
        w.apply(Event::Weather(Weather::CLEAR));
        run(&mut w, 400);
        assert_eq!(w.stats.partitions, 2);
        let applied: Vec<usize> = w
            .cluster
            .nodes()
            .iter()
            .map(|n| n.applied().len())
            .collect();
        assert!(applied.windows(2).all(|p| p[0] == p[1]), "{applied:?}");
    }

    #[test]
    fn a_failure_prints_the_seed_the_backend_and_the_recent_faults() {
        let failure = Failure {
            seed: 77,
            backend: "memory",
            tick: 12,
            violation: Violation {
                rule: "election safety",
                detail: String::from("n1 and n2 both lead term 3"),
            },
            trace: vec![String::from("t10 Heal")],
        };
        let text = failure.to_string();
        assert!(text.contains("seed 77 on memory"), "{text}");
        assert!(text.contains("tick 12"));
        assert!(text.contains("  t10 Heal"));
    }
}
