//! Turns wall-clock time into Raft ticks.
//!
//! Raft counts time in ticks and never reads a clock. A real node needs
//! something that says how many ticks have passed since it last looked.
//! [`TickClock`] does that without sleeping itself: the node loop asks how
//! long until the next tick, waits for messages that long, then asks how
//! many ticks are due.

use std::time::{Duration, Instant};

/// Most ticks returned at once. After a long stall, such as a suspended
/// process, the clock gives this many and skips the rest. Replaying every
/// missed tick would make a node campaign for no reason.
pub const MAX_BURST: u32 = 4;

/// Counts fixed-length ticks against a clock the caller reads.
#[derive(Debug, Clone)]
pub struct TickClock {
    interval: Duration,
    next: Instant,
}

impl TickClock {
    /// A clock whose first tick is due one `interval` after `now`.
    ///
    /// # Panics
    ///
    /// If `interval` is zero.
    pub fn new(interval: Duration, now: Instant) -> Self {
        assert!(!interval.is_zero(), "a tick needs a length");
        Self {
            interval,
            next: now + interval,
        }
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// How many ticks are due at `now`, and marks them taken. Ticks that
    /// pile up past [`MAX_BURST`] are dropped.
    pub fn due(&mut self, now: Instant) -> u32 {
        if now < self.next {
            return 0;
        }
        let behind = now.duration_since(self.next);
        let late = (behind.as_nanos() / self.interval.as_nanos()).min(u128::from(u32::MAX)) as u32;
        let ticks = late.saturating_add(1);
        if ticks > MAX_BURST {
            self.next = now + self.interval;
            return MAX_BURST;
        }
        self.next += self.interval * ticks;
        ticks
    }

    /// How long until the next tick is due, or zero if one already is.
    pub fn until_next(&self, now: Instant) -> Duration {
        self.next.saturating_duration_since(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn nothing_is_due_before_the_interval() {
        let start = Instant::now();
        let mut clock = TickClock::new(20 * MS, start);
        assert_eq!(clock.due(start), 0);
        assert_eq!(clock.due(start + 19 * MS), 0);
        assert_eq!(clock.until_next(start + 5 * MS), 15 * MS);
    }

    #[test]
    fn one_tick_per_interval() {
        let start = Instant::now();
        let mut clock = TickClock::new(20 * MS, start);
        assert_eq!(clock.due(start + 20 * MS), 1);
        assert_eq!(clock.due(start + 21 * MS), 0);
        assert_eq!(clock.until_next(start + 21 * MS), 19 * MS);
        assert_eq!(clock.due(start + 40 * MS), 1);
    }

    #[test]
    fn a_late_wakeup_returns_the_ticks_it_missed() {
        let start = Instant::now();
        let mut clock = TickClock::new(20 * MS, start);
        assert_eq!(clock.due(start + 70 * MS), 3);
        assert_eq!(clock.until_next(start + 70 * MS), 10 * MS);
    }

    #[test]
    fn a_long_stall_is_capped_and_realigned() {
        let start = Instant::now();
        let mut clock = TickClock::new(20 * MS, start);
        let later = start + Duration::from_secs(30);
        assert_eq!(clock.due(later), MAX_BURST);
        assert_eq!(clock.due(later), 0);
        assert_eq!(clock.until_next(later), 20 * MS);
    }

    #[test]
    fn until_next_is_zero_when_a_tick_is_overdue() {
        let start = Instant::now();
        let clock = TickClock::new(20 * MS, start);
        assert_eq!(clock.until_next(start + 25 * MS), Duration::ZERO);
    }

    #[test]
    #[should_panic(expected = "needs a length")]
    fn a_zero_interval_is_refused() {
        TickClock::new(Duration::ZERO, Instant::now());
    }
}
