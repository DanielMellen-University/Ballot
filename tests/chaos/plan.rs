//! Picks what goes wrong next. A phase is a few faults followed by a stretch
//! of ticks to see what the cluster does with them. The choice depends only
//! on the random numbers and the cluster's shape, so a seed replays it.

use ballot::types::NodeId;

use crate::rng::Rng;
use crate::world::{Event, Weather};

/// Which faults a run may use and how long it goes on.
#[derive(Debug, Clone)]
pub struct Config {
    /// Nodes the cluster starts with.
    pub size: usize,
    /// Ticks of chaos before the cluster is healed and checked for good.
    pub ticks: u64,
    /// Add and remove nodes while the cluster runs.
    pub membership: bool,
    /// Fold applied logs into snapshots.
    pub compaction: bool,
    /// Deliver some messages twice.
    pub duplicates: bool,
    /// Most nodes the cluster may ever hold at once, learners included.
    pub max_nodes: usize,
}

impl Config {
    pub fn new(size: usize, ticks: u64) -> Self {
        Config {
            size,
            ticks,
            membership: false,
            compaction: false,
            duplicates: true,
            max_nodes: size + 2,
        }
    }

    pub fn with_membership(mut self) -> Self {
        self.membership = true;
        self
    }

    pub fn with_compaction(mut self) -> Self {
        self.compaction = true;
        self
    }

    pub fn without_duplicates(mut self) -> Self {
        self.duplicates = false;
        self
    }
}

/// The cluster as the planner sees it.
pub struct Situation<'a> {
    pub ids: &'a [NodeId],
    pub down: &'a [NodeId],
    pub members: &'a [NodeId],
}

pub struct Phase {
    pub events: Vec<Event>,
    pub ticks: u64,
}

/// Nodes that never drop below this many members, so a majority can exist.
pub const MIN_MEMBERS: usize = 3;

pub fn next_phase(rng: &mut Rng, cfg: &Config, s: &Situation) -> Phase {
    let mut events = Vec::new();
    for _ in 0..1 + rng.below(3) {
        if let Some(event) = fault(rng, cfg, s) {
            events.push(event);
        }
    }
    if cfg.compaction && rng.chance(700) {
        for _ in 0..2 {
            events.push(Event::Compact(*rng.pick(s.ids)));
        }
    }
    Phase {
        events,
        ticks: 20 + rng.below(100),
    }
}

fn up_nodes(s: &Situation) -> Vec<NodeId> {
    s.ids
        .iter()
        .copied()
        .filter(|n| !s.down.contains(n))
        .collect()
}

fn fault(rng: &mut Rng, cfg: &Config, s: &Situation) -> Option<Event> {
    let up = up_nodes(s);
    match rng.below(100) {
        0..=14 => Some(Event::Weather(weather(rng, cfg))),
        15..=24 => Some(Event::Isolate(*rng.pick(s.ids))),
        25..=34 => {
            let take = 1 + rng.below(s.ids.len() as u64 / 2) as usize;
            let start = rng.below(s.ids.len() as u64) as usize;
            let group = (0..take)
                .map(|k| s.ids[(start + k) % s.ids.len()])
                .collect();
            Some(Event::Split(group))
        }
        35..=39 => {
            let from = *rng.pick(s.ids);
            let to = *rng.pick(s.ids);
            (from != to).then_some(Event::CutOneWay { from, to })
        }
        40..=49 => Some(Event::Heal),
        50..=59 => (!up.is_empty()).then(|| Event::Crash(*rng.pick(&up))),
        60..=69 => (!s.down.is_empty()).then(|| Event::Restart(*rng.pick(s.down))),
        70..=77 => (!up.is_empty()).then(|| Event::Bounce(*rng.pick(&up))),
        78..=85 if cfg.membership && s.ids.len() < cfg.max_nodes => Some(Event::Join),
        86..=91 if cfg.membership && s.members.len() > MIN_MEMBERS => {
            Some(Event::Leave(*rng.pick(s.members)))
        }
        _ => None,
    }
}

fn weather(rng: &mut Rng, cfg: &Config) -> Weather {
    let duplicate = |rng: &mut Rng, top: u64| {
        if cfg.duplicates {
            rng.below(top) as u16
        } else {
            0
        }
    };
    match rng.below(4) {
        0 => Weather::CLEAR,
        1 => Weather {
            drop_per_thousand: rng.below(80) as u16,
            duplicate_per_thousand: duplicate(rng, 100),
            delay_max: rng.below(3) as u32,
            reorder: false,
        },
        2 => Weather {
            drop_per_thousand: rng.below(250) as u16,
            duplicate_per_thousand: duplicate(rng, 300),
            delay_max: rng.below(6) as u32,
            reorder: true,
        },
        _ => Weather {
            drop_per_thousand: 300 + rng.below(300) as u16,
            duplicate_per_thousand: duplicate(rng, 500),
            delay_max: 2 + rng.below(12) as u32,
            reorder: true,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(n: u64) -> Vec<NodeId> {
        (1..=n).map(NodeId::new).collect()
    }

    fn draw(
        seed: u64,
        cfg: &Config,
        ids: &[NodeId],
        down: &[NodeId],
        members: &[NodeId],
    ) -> Vec<Event> {
        let mut rng = Rng::new(seed, 2);
        let s = Situation { ids, down, members };
        (0..400)
            .flat_map(|_| next_phase(&mut rng, cfg, &s).events)
            .collect()
    }

    #[test]
    fn a_seed_replays_the_same_phases() {
        let ids = nodes(5);
        let cfg = Config::new(5, 500).with_membership().with_compaction();
        assert_eq!(
            draw(4, &cfg, &ids, &[], &ids),
            draw(4, &cfg, &ids, &[], &ids)
        );
        assert_ne!(
            draw(4, &cfg, &ids, &[], &ids),
            draw(5, &cfg, &ids, &[], &ids)
        );
    }

    #[test]
    fn membership_and_compaction_appear_only_when_asked_for() {
        let ids = nodes(5);
        let plain = draw(1, &Config::new(5, 500), &ids, &[], &ids);
        assert!(
            plain
                .iter()
                .all(|e| !matches!(e, Event::Join | Event::Leave(_) | Event::Compact(_)))
        );
        let cfg = Config::new(5, 500).with_membership().with_compaction();
        let full = draw(1, &cfg, &ids, &[], &ids);
        assert!(full.iter().any(|e| matches!(e, Event::Join)));
        assert!(full.iter().any(|e| matches!(e, Event::Leave(_))));
        assert!(full.iter().any(|e| matches!(e, Event::Compact(_))));
    }

    #[test]
    fn every_kind_of_fault_shows_up() {
        let ids = nodes(5);
        let down = [NodeId::new(2)];
        let cfg = Config::new(5, 500).with_membership().with_compaction();
        let events = draw(9, &cfg, &ids, &down, &ids);
        for (name, found) in [
            (
                "isolate",
                events.iter().any(|e| matches!(e, Event::Isolate(_))),
            ),
            ("split", events.iter().any(|e| matches!(e, Event::Split(_)))),
            (
                "one way",
                events.iter().any(|e| matches!(e, Event::CutOneWay { .. })),
            ),
            ("heal", events.contains(&Event::Heal)),
            (
                "weather",
                events.iter().any(|e| matches!(e, Event::Weather(_))),
            ),
            ("crash", events.iter().any(|e| matches!(e, Event::Crash(_)))),
            (
                "restart",
                events.iter().any(|e| matches!(e, Event::Restart(_))),
            ),
            (
                "bounce",
                events.iter().any(|e| matches!(e, Event::Bounce(_))),
            ),
        ] {
            assert!(found, "no {name} in 400 phases");
        }
    }

    #[test]
    fn crashes_pick_live_nodes_restarts_pick_dead_ones_and_the_group_stays_small() {
        let ids = nodes(5);
        let down = [NodeId::new(2), NodeId::new(4)];
        let events = draw(2, &Config::new(5, 500), &ids, &down, &ids);
        for e in &events {
            match e {
                Event::Crash(n) | Event::Bounce(n) => assert!(!down.contains(n)),
                Event::Restart(n) => assert!(down.contains(n)),
                Event::Split(group) => assert!(group.len() <= 2 && !group.is_empty()),
                Event::CutOneWay { from, to } => assert_ne!(from, to),
                _ => {}
            }
        }
    }

    #[test]
    fn the_cluster_never_shrinks_below_three_or_grows_past_the_limit() {
        let ids = nodes(3);
        let cfg = Config::new(3, 500).with_membership();
        assert!(
            !draw(3, &cfg, &ids, &[], &ids)
                .iter()
                .any(|e| matches!(e, Event::Leave(_)))
        );
        let full = nodes(cfg.max_nodes as u64);
        assert!(
            !draw(3, &cfg, &full, &[], &full)
                .iter()
                .any(|e| matches!(e, Event::Join))
        );
    }

    #[test]
    fn duplicates_can_be_switched_off() {
        let ids = nodes(3);
        let cfg = Config::new(3, 500).without_duplicates();
        let events = draw(6, &cfg, &ids, &[], &ids);
        let weathers: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                Event::Weather(w) => Some(w),
                _ => None,
            })
            .collect();
        assert!(!weathers.is_empty());
        assert!(weathers.iter().all(|w| w.duplicate_per_thousand == 0));
        let on = draw(6, &Config::new(3, 500), &ids, &[], &ids);
        assert!(
            on.iter()
                .any(|e| matches!(e, Event::Weather(w) if w.duplicate_per_thousand > 0))
        );
    }

    #[test]
    fn phases_last_a_bounded_number_of_ticks_and_the_config_keeps_its_shape() {
        let cfg = Config::new(5, 700);
        assert_eq!((cfg.size, cfg.ticks, cfg.max_nodes), (5, 700, 7));
        let ids = nodes(5);
        let s = Situation {
            ids: &ids,
            down: &[],
            members: &ids,
        };
        let mut rng = Rng::new(1, 2);
        for _ in 0..200 {
            let phase = next_phase(&mut rng, &cfg, &s);
            assert!((20..120).contains(&phase.ticks));
            assert!(phase.events.len() <= 3);
        }
    }
}
