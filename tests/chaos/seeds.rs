//! The seeds every suite runs. They are fixed so a green run means the same
//! thing every time and a red one names the seed that broke.
//!
//! To replay one seed, or to try a different range:
//!
//! ```text
//! CHAOS_SEED=17 cargo test --test chaos memory_three -- --nocapture
//! CHAOS_SEEDS=5000..5200 cargo test --test chaos memory_three
//! ```

use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::backend::Backend;
use crate::plan::Config;
use crate::run::{Report, run};
use crate::world::Stats;

pub struct Suite {
    pub name: &'static str,
    pub seeds: Range<u64>,
    pub config: fn() -> Config,
}

/// Read `CHAOS_SEED` (one seed) or `CHAOS_SEEDS` (`start..end`) over a
/// suite's own range. A single seed wins.
pub fn choose(
    own: Range<u64>,
    seed: Option<&str>,
    seeds: Option<&str>,
) -> Result<Range<u64>, String> {
    let number = |text: &str| {
        text.trim()
            .parse::<u64>()
            .map_err(|_| format!("{text:?} is not a number"))
    };
    if let Some(seed) = seed {
        let n = number(seed)?;
        return Ok(n..n + 1);
    }
    if let Some(seeds) = seeds {
        let (start, end) = seeds
            .split_once("..")
            .ok_or_else(|| format!("{seeds:?} is not start..end"))?;
        let range = number(start)?..number(end)?;
        if range.is_empty() {
            return Err(format!("{seeds:?} has no seeds"));
        }
        return Ok(range);
    }
    Ok(own)
}

/// What the seeds of one suite did, added up.
#[derive(Debug, Default)]
pub struct Totals {
    pub runs: u64,
    pub stats: Stats,
    pub terms_led: usize,
}

impl Totals {
    fn add(&mut self, report: &Report) {
        let (t, s) = (&mut self.stats, &report.stats);
        self.runs += 1;
        self.terms_led += report.terms_led;
        t.ticks += s.ticks;
        t.writes_accepted += s.writes_accepted;
        t.writes_refused += s.writes_refused;
        t.crashes += s.crashes;
        t.restarts += s.restarts;
        t.partitions += s.partitions;
        t.joins += s.joins;
        t.leaves += s.leaves;
        t.compactions += s.compactions;
        t.snapshots_installed += s.snapshots_installed;
    }
}

/// Run every seed of `suite` and stop at the first one that breaks a rule or
/// panics, saying which seed and how to replay it.
pub fn run_suite<B: Backend>(suite: &Suite) -> Totals {
    let seeds = choose(
        suite.seeds.clone(),
        std::env::var("CHAOS_SEED").ok().as_deref(),
        std::env::var("CHAOS_SEEDS").ok().as_deref(),
    )
    .unwrap_or_else(|e| panic!("bad CHAOS_SEED or CHAOS_SEEDS: {e}"));
    let config = (suite.config)();
    let mut totals = Totals::default();
    for seed in seeds.clone() {
        match catch_unwind(AssertUnwindSafe(|| run::<B>(&config, seed))) {
            Ok(Ok(report)) => totals.add(&report),
            Ok(Err(failure)) => panic!(
                "{failure}replay: CHAOS_SEED={seed} cargo test --test chaos {} -- --nocapture",
                suite.name
            ),
            Err(_) => panic!(
                "seed {seed} on {} panicked, see the message above\nreplay: CHAOS_SEED={seed} cargo test --test chaos {} -- --nocapture",
                B::NAME,
                suite.name
            ),
        }
    }
    println!(
        "{}: seeds {}..{} kept every rule ({} runs, {} ticks, {} writes, {} crashes, {} partitions, {} joins, {} leaves, {} snapshots, {} installed)",
        suite.name,
        seeds.start,
        seeds.end,
        totals.runs,
        totals.stats.ticks,
        totals.stats.writes_accepted,
        totals.stats.crashes,
        totals.stats.partitions,
        totals.stats.joins,
        totals.stats.leaves,
        totals.stats.compactions,
        totals.stats.snapshots_installed,
    );
    totals
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_suite_runs_its_own_seeds_unless_told_otherwise() {
        assert_eq!(choose(0..40, None, None), Ok(0..40));
        assert_eq!(choose(0..40, Some("17"), Some("1..9")), Ok(17..18));
        assert_eq!(choose(0..40, None, Some("5000..5200")), Ok(5000..5200));
        assert_eq!(choose(0..40, None, Some(" 3 .. 4 ")), Ok(3..4));
    }

    #[test]
    fn bad_overrides_are_refused_with_a_reason() {
        for (seed, seeds) in [
            (Some("x"), None),
            (None, Some("5")),
            (None, Some("9..3")),
            (None, Some("a..b")),
        ] {
            assert!(choose(0..1, seed, seeds).is_err(), "{seed:?} {seeds:?}");
        }
    }
}
