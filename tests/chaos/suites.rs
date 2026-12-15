//! The suites, one test each. Every seed range here is part of the record
//! of what has been run: change a range and the test still replays the same
//! seeds the next time.

use crate::backend::Memory;
use crate::plan::Config;
use crate::seeds::{Suite, run_suite};

pub const MEMORY_THREE: Suite = Suite {
    name: "memory_three",
    seeds: 1000..1040,
    config: || Config::new(3, 1500),
};

#[test]
fn memory_three() {
    let totals = run_suite::<Memory>(&MEMORY_THREE);
    assert!(totals.stats.crashes > 0 && totals.stats.partitions > 0);
    assert!(totals.stats.writes_accepted > 0);
}
