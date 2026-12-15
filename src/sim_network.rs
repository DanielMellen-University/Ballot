//! A caller-driven, in-process message transport for deterministic tests.

use std::collections::{BTreeMap, BTreeSet};

use crate::types::NodeId;

/// An owned payload with its sender and recipient.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<T> {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: T,
}

/// Whether a send was queued, deliberately lost, or unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    Queued,
    Dropped,
    CapacityExceeded,
}

/// A single-process transport. It creates no threads or sockets.
pub struct SimNetwork<T> {
    tick: u64,
    rng: u64,
    drop_per_thousand: u16,
    duplicate_per_thousand: u16,
    delay_ticks: u32,
    jitter_ticks: u32,
    reorder_same_tick: bool,
    next_sequence: u64,
    blocked: BTreeSet<(NodeId, NodeId)>,
    pending: BTreeMap<(u64, u64, u64), Message<T>>,
}

impl<T> Default for SimNetwork<T> {
    fn default() -> Self {
        Self::new(0)
    }
}

impl<T> SimNetwork<T> {
    /// Create a network whose random choices depend only on this seed and input history.
    pub fn new(seed: u64) -> Self {
        Self {
            tick: 0,
            rng: seed,
            drop_per_thousand: 0,
            duplicate_per_thousand: 0,
            delay_ticks: 0,
            jitter_ticks: 0,
            reorder_same_tick: false,
            next_sequence: 0,
            blocked: BTreeSet::new(),
            pending: BTreeMap::new(),
        }
    }

    fn random(&mut self) -> u64 {
        // SplitMix64: fixed wrapping arithmetic, including seed zero.
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Set the loss rate from 0 to 1000 (inclusive). Rejects other values.
    pub fn set_drop_per_thousand(&mut self, rate: u16) -> bool {
        if rate > 1000 {
            return false;
        }
        self.drop_per_thousand = rate;
        true
    }

    /// Set how often [`SimNetwork::send_cloned`] delivers a message twice, from
    /// 0 to 1000 (inclusive). Rejects other values.
    pub fn set_duplicate_per_thousand(&mut self, rate: u16) -> bool {
        if rate > 1000 {
            return false;
        }
        self.duplicate_per_thousand = rate;
        true
    }

    /// Current simulated time, in caller-defined ticks.
    pub fn now(&self) -> u64 {
        self.tick
    }

    /// Advance without reading a host clock. Returns false on overflow.
    pub fn advance(&mut self, ticks: u64) -> bool {
        let Some(next) = self.tick.checked_add(ticks) else {
            return false;
        };
        self.tick = next;
        true
    }

    /// Set the fixed delay applied to newly sent messages.
    pub fn set_delay(&mut self, ticks: u32) {
        self.delay_ticks = ticks;
        self.jitter_ticks = 0;
    }

    /// Set an inclusive delay range for future messages. Rejects reversed bounds.
    pub fn set_delay_range(&mut self, minimum: u32, maximum: u32) -> bool {
        let Some(jitter) = maximum.checked_sub(minimum) else {
            return false;
        };
        self.delay_ticks = minimum;
        self.jitter_ticks = jitter;
        true
    }

    /// Shuffle messages sharing a delivery tick. The default preserves send order.
    pub fn set_reorder_same_tick(&mut self, enabled: bool) {
        self.reorder_same_tick = enabled;
    }

    /// Block or heal one directed link.
    pub fn set_link_blocked(&mut self, from: NodeId, to: NodeId, blocked: bool) {
        if blocked {
            self.blocked.insert((from, to));
        } else {
            self.blocked.remove(&(from, to));
        }
    }

    /// Set or heal both directions of all links crossing two node groups.
    /// Overlapping groups do not block a node's link to itself.
    pub fn set_partition(&mut self, left: &[NodeId], right: &[NodeId], blocked: bool) {
        for &from in left {
            for &to in right {
                if from != to {
                    self.set_link_blocked(from, to, blocked);
                    self.set_link_blocked(to, from, blocked);
                }
            }
        }
    }

    /// Attempt to queue a message from one node to another.
    pub fn send(&mut self, from: NodeId, to: NodeId, payload: T) -> SendOutcome {
        if self.blocked.contains(&(from, to)) {
            return SendOutcome::Dropped;
        }
        if self.drop_per_thousand != 0 && self.random() % 1000 < u64::from(self.drop_per_thousand) {
            return SendOutcome::Dropped;
        }
        let jitter = if self.jitter_ticks == 0 {
            0
        } else {
            self.random() % (u64::from(self.jitter_ticks) + 1)
        };
        let delay = u64::from(self.delay_ticks) + jitter;
        let Some(at) = self.tick.checked_add(delay) else {
            return SendOutcome::CapacityExceeded;
        };
        let sequence = self.next_sequence;
        let Some(next) = sequence.checked_add(1) else {
            return SendOutcome::CapacityExceeded;
        };
        self.next_sequence = next;
        let priority = if self.reorder_same_tick {
            self.random()
        } else {
            0
        };
        self.pending
            .insert((at, priority, sequence), Message { from, to, payload });
        SendOutcome::Queued
    }

    /// Take the next available message.
    pub fn pop_ready(&mut self) -> Option<Message<T>> {
        loop {
            let (&(scheduled, _, _), _) = self.pending.first_key_value()?;
            if scheduled > self.tick {
                return None;
            }
            let (_, message) = self.pending.pop_first()?;
            if !self.blocked.contains(&(message.from, message.to)) {
                return Some(message);
            }
        }
    }
}

impl<T: Clone> SimNetwork<T> {
    /// Like [`SimNetwork::send`], and with the duplicate rate set, sometimes
    /// sends a second copy that is dropped, delayed and ordered on its own.
    /// With the rate at zero this is exactly `send` and draws no extra
    /// random numbers, so seeded runs that never duplicate are unchanged.
    pub fn send_cloned(&mut self, from: NodeId, to: NodeId, payload: T) -> SendOutcome {
        let twice = self.duplicate_per_thousand != 0
            && self.random() % 1000 < u64::from(self.duplicate_per_thousand);
        let copy = twice.then(|| payload.clone());
        let outcome = self.send(from, to, payload);
        if let Some(copy) = copy {
            self.send(from, to, copy);
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> NodeId {
        NodeId::new(id)
    }

    #[test]
    fn partition_blocks_cross_group_links_but_not_within_a_group() {
        let mut net = SimNetwork::new(7);
        net.set_partition(&[node(1), node(2)], &[node(3)], true);
        assert_eq!(net.send(node(1), node(3), 1), SendOutcome::Dropped);
        assert_eq!(net.send(node(3), node(2), 2), SendOutcome::Dropped);
        assert_eq!(net.send(node(1), node(2), 3), SendOutcome::Queued);
        assert_eq!(net.pop_ready().unwrap().payload, 3);
        net.set_partition(&[node(1), node(2)], &[node(3)], false);
        assert_eq!(net.send(node(1), node(3), 4), SendOutcome::Queued);
        assert_eq!(net.pop_ready().unwrap().payload, 4);
    }

    #[test]
    fn a_blocked_link_drops_new_and_due_messages_but_not_the_reverse() {
        let mut net = SimNetwork::new(7);
        net.set_delay(2);
        assert_eq!(net.send(node(1), node(2), 1), SendOutcome::Queued);
        net.set_link_blocked(node(1), node(2), true);
        assert_eq!(net.send(node(1), node(2), 2), SendOutcome::Dropped);
        assert_eq!(net.send(node(2), node(1), 3), SendOutcome::Queued);
        assert!(net.advance(2));
        assert_eq!(net.pop_ready().unwrap().payload, 3);
        assert!(net.pop_ready().is_none());
        net.set_link_blocked(node(1), node(2), false);
        net.set_delay(0);
        assert_eq!(net.send(node(1), node(2), 4), SendOutcome::Queued);
        assert_eq!(net.pop_ready().unwrap().payload, 4);
    }

    #[test]
    fn same_tick_reordering_preserves_all_messages_but_not_fifo() {
        let mut net = SimNetwork::new(7);
        net.set_reorder_same_tick(true);
        for value in 0..20 {
            assert_eq!(net.send(node(1), node(2), value), SendOutcome::Queued);
        }
        let mut delivered = std::iter::from_fn(|| net.pop_ready())
            .map(|message| message.payload)
            .collect::<Vec<_>>();
        assert_ne!(delivered, (0..20).collect::<Vec<_>>());
        delivered.sort_unstable();
        assert_eq!(delivered, (0..20).collect::<Vec<_>>());
    }

    #[test]
    fn random_delays_stay_inside_the_configured_bounds() {
        let mut net = SimNetwork::new(9);
        assert!(net.set_delay_range(2, 5));
        assert!(!net.set_delay_range(5, 2));
        for value in 0..24 {
            assert_eq!(net.send(node(1), node(2), value), SendOutcome::Queued);
        }
        assert!(
            net.pending
                .keys()
                .all(|&(tick, _, _)| (2..=5).contains(&tick))
        );
        assert!(net.pending.keys().any(|&(tick, _, _)| tick == 2));
        assert!(net.pending.keys().any(|&(tick, _, _)| tick == 5));
    }

    #[test]
    fn loss_settings_cover_both_extremes_and_reject_invalid_rates() {
        let mut net = SimNetwork::new(7);
        assert!(net.set_drop_per_thousand(1000));
        assert!(!net.set_drop_per_thousand(1001));
        assert_eq!(net.send(node(1), node(2), 1), SendOutcome::Dropped);
        assert!(net.pop_ready().is_none());
        assert!(net.set_drop_per_thousand(0));
        assert_eq!(net.send(node(1), node(2), 2), SendOutcome::Queued);
        assert_eq!(net.pop_ready().unwrap().payload, 2);
    }

    #[test]
    fn delivery_waits_for_its_scheduled_tick() {
        let mut net = SimNetwork::default();
        net.set_delay(3);
        assert_eq!(net.send(node(1), node(2), 8), SendOutcome::Queued);
        assert!(net.advance(2));
        assert!(net.pop_ready().is_none());
        assert!(net.advance(1));
        assert_eq!(net.pop_ready().unwrap().payload, 8);
    }

    #[test]
    fn clock_progress_is_explicit_and_overflow_leaves_time_unchanged() {
        let mut net = SimNetwork::<u8>::default();
        assert_eq!(net.now(), 0);
        assert!(net.advance(5));
        assert_eq!(net.now(), 5);
        assert!(!net.advance(u64::MAX));
        assert_eq!(net.now(), 5);
    }

    #[test]
    fn healthy_transport_delivers_in_send_order() {
        let mut net = SimNetwork::default();
        net.send(node(2), node(1), String::from("first"));
        net.send(node(1), node(2), String::from("second"));
        let message = net.pop_ready().unwrap();
        assert_eq!((message.from, message.to), (node(2), node(1)));
        assert_eq!(message.payload, "first");
        assert_eq!(net.pop_ready().unwrap().payload, "second");
        assert!(net.pop_ready().is_none());
    }

    #[test]
    fn a_duplicate_rate_of_one_thousand_delivers_everything_twice() {
        let mut net = SimNetwork::default();
        assert!(net.set_duplicate_per_thousand(1000));
        net.send_cloned(node(1), node(2), 7);
        assert_eq!(net.pop_ready().unwrap().payload, 7);
        assert_eq!(net.pop_ready().unwrap().payload, 7);
        assert!(net.pop_ready().is_none());
        assert!(!net.set_duplicate_per_thousand(1001));
    }

    #[test]
    fn with_no_duplicates_send_cloned_matches_send() {
        let mut a = SimNetwork::new(5);
        let mut b = SimNetwork::new(5);
        for net in [&mut a, &mut b] {
            net.set_drop_per_thousand(300);
            net.set_delay_range(0, 4);
            net.set_reorder_same_tick(true);
        }
        let mut seen = (Vec::new(), Vec::new());
        for n in 0..200u32 {
            a.send(node(1), node(2), n);
            b.send_cloned(node(1), node(2), n);
            a.advance(1);
            b.advance(1);
            while let Some(m) = a.pop_ready() {
                seen.0.push(m.payload);
            }
            while let Some(m) = b.pop_ready() {
                seen.1.push(m.payload);
            }
        }
        assert_eq!(seen.0, seen.1);
    }
}
