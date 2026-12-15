//! A whole chaos run for one seed: faults and writes for a while, then a
//! healed network, and a check that the cluster settles on one leader with
//! identical committed logs everywhere.

use ballot::{
    log::Command,
    types::{LogIndex, Term},
};

use crate::backend::Backend;
use crate::checker::Violation;
use crate::plan::{Config, Situation, next_phase};
use crate::rng::Rng;
use crate::view::NodeView;
use crate::world::{Event, Failure, Stats, Weather, World};

/// Ticks of quiet the healed cluster gets to settle before the run fails.
const SETTLE_LIMIT: u64 = 4000;

/// A write goes out every this many ticks during chaos.
const WRITE_EVERY: u64 = 3;

/// What a run that kept every rule looked like.
#[derive(Debug, Clone)]
pub struct Report {
    pub seed: u64,
    pub stats: Stats,
    /// Distinct terms that had a leader.
    pub terms_led: usize,
    /// Highest committed index at the end.
    pub committed: LogIndex,
    /// Members at the end.
    pub members: usize,
}

pub fn run<B: Backend>(cfg: &Config, seed: u64) -> Result<Report, Failure> {
    let mut world = World::new(B::fresh(&seed.to_string()), cfg.size, seed);
    let mut plan_rng = Rng::new(seed, 2);
    let mut write_rng = Rng::new(seed, 3);
    for _ in 0..150 {
        world.step()?;
    }
    while world.tick() < cfg.ticks {
        let ids = world.ids();
        let down = world.down();
        let members = world.members().unwrap_or_else(|| ids.clone());
        let phase = next_phase(
            &mut plan_rng,
            cfg,
            &Situation {
                ids: &ids,
                down: &down,
                members: &members,
            },
        );
        for event in phase.events {
            world.apply(event);
        }
        for t in 0..phase.ticks {
            if t % WRITE_EVERY == 0 {
                let to = if write_rng.chance(700) {
                    world.cluster.leader()
                } else {
                    None
                }
                .unwrap_or_else(|| *write_rng.pick(&ids));
                world.apply(Event::Write { to });
            }
            world.step()?;
        }
    }
    settle(&mut world)?;
    let views = world.views();
    let members = world.members().unwrap_or_default();
    let live: Vec<&NodeView> = views.iter().filter(|v| members.contains(&v.id)).collect();
    converged(&live).map_err(|v| world.failure(v))?;
    Ok(Report {
        seed,
        stats: world.stats.clone(),
        terms_led: world.checker().leaders().len(),
        committed: live.iter().map(|v| v.commit).max().unwrap_or_default(),
        members: members.len(),
    })
}

/// Heal everything, bring every node back, and run until the cluster has one
/// leader, every join is done and a fresh write is applied on every member.
fn settle<B: Backend>(world: &mut World<B>) -> Result<(), Failure> {
    world.apply(Event::Heal);
    world.apply(Event::Weather(Weather::CLEAR));
    for id in world.down() {
        world.apply(Event::Restart(id));
    }
    let marker = Command::Put {
        key: b"settled".to_vec(),
        value: world.tick().to_le_bytes().to_vec(),
    };
    // Where the final write went, and the term of the leader that took it.
    let mut marker_at: Option<(LogIndex, Term)> = None;
    for _ in 0..SETTLE_LIMIT {
        world.step()?;
        let leaders = world.cluster.leaders();
        if world.pending_joins() > 0 || leaders.len() != 1 {
            continue;
        }
        let (leader, term) = leaders[0];
        match marker_at {
            Some((index, at)) if at == term => {
                let views = world.views();
                let members = world.members().unwrap_or_default();
                let live = views.iter().filter(|v| members.contains(&v.id));
                if live.into_iter().all(|v| v.applied_to() >= index) {
                    return Ok(());
                }
            }
            _ => {
                marker_at = world
                    .cluster
                    .propose_to(leader, marker.clone())
                    .ok()
                    .map(|index| (index, term));
            }
        }
    }
    Err(world.failure(Violation {
        rule: "convergence",
        detail: format!(
            "no single leader with the final write applied everywhere after {SETTLE_LIMIT} ticks"
        ),
    }))
}

/// Every member holds the same committed log and has applied the same
/// entries. Logs may start at different snapshots, so they are compared
/// from the highest snapshot on.
pub fn converged(members: &[&NodeView]) -> Result<(), Violation> {
    let fail = |detail: String| {
        Err(Violation {
            rule: "convergence",
            detail,
        })
    };
    let Some(first) = members.first() else {
        return fail(String::from("no members left"));
    };
    let from = members
        .iter()
        .map(|v| v.snapshot_index)
        .max()
        .unwrap_or_default();
    for v in members {
        if v.commit != first.commit || v.applied_to() != first.applied_to() {
            return fail(format!(
                "{} commits {} and applied {} but {} commits {} and applied {}",
                v.id,
                v.commit,
                v.applied_to(),
                first.id,
                first.commit,
                first.applied_to()
            ));
        }
        let mine: Vec<_> = v.committed().filter(|s| s.index > from).collect();
        let theirs: Vec<_> = first.committed().filter(|s| s.index > from).collect();
        if mine != theirs {
            return fail(format!(
                "{} and {} hold different committed logs",
                v.id, first.id
            ));
        }
        let applied: Vec<_> = v.applied.iter().filter(|s| s.index > from).collect();
        let first_applied: Vec<_> = first.applied.iter().filter(|s| s.index > from).collect();
        if applied != first_applied {
            return fail(format!(
                "{} and {} applied different entries",
                v.id, first.id
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Memory;
    use crate::view::build::*;

    fn agreeing(n: u64) -> NodeView {
        let mut v = with_log(follower(n, 2), &[(1, 1), (2, 2), (2, 3)]);
        v.commit = LogIndex::new(3);
        v.applied = v.log.clone();
        v
    }

    #[test]
    fn identical_committed_logs_converge() {
        let (a, b, c) = (agreeing(1), agreeing(2), agreeing(3));
        assert_eq!(converged(&[&a, &b, &c]), Ok(()));
    }

    #[test]
    fn a_node_that_lags_or_disagrees_does_not_converge() {
        let a = agreeing(1);
        let mut lag = agreeing(2);
        lag.commit = LogIndex::new(2);
        lag.applied.truncate(2);
        assert!(
            converged(&[&a, &lag])
                .unwrap_err()
                .detail
                .contains("commits 2")
        );

        let mut other = agreeing(3);
        other.log[1].digest = 99;
        let err = converged(&[&a, &other]).unwrap_err();
        assert!(err.detail.contains("different committed logs"), "{err}");

        let mut applied = agreeing(4);
        applied.applied[0].digest = 5;
        let err = converged(&[&a, &applied]).unwrap_err();
        assert!(err.detail.contains("applied different"), "{err}");
        assert!(converged(&[]).is_err());
    }

    #[test]
    fn logs_are_compared_from_the_highest_snapshot() {
        let a = agreeing(1);
        let mut folded = agreeing(2);
        folded.snapshot_index = LogIndex::new(2);
        folded.snapshot_term = Term::new(2);
        folded.log.drain(..2);
        folded.applied.drain(..2);
        assert_eq!(converged(&[&a, &folded]), Ok(()));
    }

    #[test]
    fn a_short_run_keeps_every_rule_and_does_real_work() {
        let cfg = Config::new(3, 600);
        let report = run::<Memory>(&cfg, 1).unwrap_or_else(|f| panic!("{f}"));
        assert_eq!(report.seed, 1);
        assert_eq!(report.members, 3);
        assert!(report.stats.ticks >= 600);
        assert!(report.stats.writes_accepted > 10);
        assert!(report.committed.get() > 5);
        assert!(report.terms_led >= 1);
    }
}
