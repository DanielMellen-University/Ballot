//! The suites, one test each. Every seed range here is part of the record
//! of what has been run: change a range and the test still replays the same
//! seeds the next time.

use crate::backend::{Disk, Memory};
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

pub const MEMORY_FIVE: Suite = Suite {
    name: "memory_five",
    seeds: 2000..2030,
    config: || Config::new(5, 1500),
};

#[test]
fn memory_five() {
    let totals = run_suite::<Memory>(&MEMORY_FIVE);
    assert!(totals.stats.crashes > 0 && totals.stats.partitions > 0);
    assert!(totals.stats.writes_accepted > 0);
}

pub const MEMORY_COMPACTION: Suite = Suite {
    name: "memory_compaction",
    seeds: 3000..3030,
    config: || Config::new(3, 1500).with_compaction(),
};

#[test]
fn memory_compaction() {
    let totals = run_suite::<Memory>(&MEMORY_COMPACTION);
    assert!(
        totals.stats.compactions > 200,
        "{}",
        totals.stats.compactions
    );
    assert!(totals.stats.snapshots_installed > 5);
}

pub const MEMORY_MEMBERSHIP: Suite = Suite {
    name: "memory_membership",
    seeds: 4000..4030,
    config: || Config::new(3, 2000).with_membership(),
};

#[test]
fn memory_membership() {
    let totals = run_suite::<Memory>(&MEMORY_MEMBERSHIP);
    assert!(totals.stats.joins > 20, "{}", totals.stats.joins);
    assert!(totals.stats.leaves > 5, "{}", totals.stats.leaves);
}

pub const MEMORY_EVERYTHING: Suite = Suite {
    name: "memory_everything",
    seeds: 5000..5025,
    config: || Config::new(5, 2000).with_membership().with_compaction(),
};

#[test]
fn memory_everything() {
    let totals = run_suite::<Memory>(&MEMORY_EVERYTHING);
    assert!(totals.stats.joins > 10 && totals.stats.compactions > 100);
}

pub const DISK_THREE: Suite = Suite {
    name: "disk_three",
    seeds: 6000..6024,
    config: || Config::new(3, 1200),
};

#[test]
fn disk_three() {
    let totals = run_suite::<Disk>(&DISK_THREE);
    assert!(totals.stats.restarts > 20, "{}", totals.stats.restarts);
}

pub const DISK_EVERYTHING: Suite = Suite {
    name: "disk_everything",
    seeds: 7000..7024,
    config: || Config::new(3, 1500).with_membership().with_compaction(),
};

#[test]
fn disk_everything() {
    let totals = run_suite::<Disk>(&DISK_EVERYTHING);
    assert!(totals.stats.restarts > 10 && totals.stats.compactions > 20);
}

#[cfg(feature = "bedrock")]
mod bedrock {
    use super::*;
    use crate::backend::Bedrock;

    pub const BEDROCK_THREE: Suite = Suite {
        name: "bedrock_three",
        seeds: 8000..8012,
        config: || Config::new(3, 1200),
    };

    #[test]
    fn bedrock_three() {
        let totals = run_suite::<Bedrock>(&BEDROCK_THREE);
        assert!(totals.stats.restarts > 10, "{}", totals.stats.restarts);
    }

    pub const BEDROCK_EVERYTHING: Suite = Suite {
        name: "bedrock_everything",
        seeds: 9000..9012,
        config: || Config::new(3, 1500).with_membership().with_compaction(),
    };

    #[test]
    fn bedrock_everything() {
        let totals = run_suite::<Bedrock>(&BEDROCK_EVERYTHING);
        assert!(totals.stats.restarts > 10 && totals.stats.compactions > 10);
    }
}

/// Longer runs over fresh seeds. Ignored by default, run them in release:
/// `cargo test --release --test chaos -- --ignored --nocapture`
mod long {
    use super::*;

    pub const LONG_MEMORY: Suite = Suite {
        name: "long_memory",
        seeds: 100_000..100_200,
        config: || Config::new(5, 4000).with_membership().with_compaction(),
    };

    #[test]
    #[ignore = "long, run in release"]
    fn long_memory() {
        run_suite::<Memory>(&LONG_MEMORY);
    }

    pub const LONG_DISK: Suite = Suite {
        name: "long_disk",
        seeds: 200_000..200_060,
        config: || Config::new(3, 4000).with_membership().with_compaction(),
    };

    #[test]
    #[ignore = "long, run in release"]
    fn long_disk() {
        run_suite::<Disk>(&LONG_DISK);
    }

    #[cfg(feature = "bedrock")]
    pub const LONG_BEDROCK: Suite = Suite {
        name: "long_bedrock",
        seeds: 300_000..300_060,
        config: || Config::new(3, 4000).with_membership().with_compaction(),
    };

    #[cfg(feature = "bedrock")]
    #[test]
    #[ignore = "long, run in release"]
    fn long_bedrock() {
        run_suite::<crate::backend::Bedrock>(&LONG_BEDROCK);
    }
}
