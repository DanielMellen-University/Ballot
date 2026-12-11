//! A caller-driven, in-process message transport for deterministic tests.

use std::collections::BTreeMap;

use crate::types::NodeId;

/// An owned payload with its sender and recipient.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<T> {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: T,
}

/// A single-process transport. It creates no threads or sockets.
pub struct SimNetwork<T> {
    tick: u64,
    delay_ticks: u32,
    next_sequence: u64,
    pending: BTreeMap<(u64, u64), Message<T>>,
}

impl<T> Default for SimNetwork<T> {
    fn default() -> Self {
        Self {
            tick: 0,
            delay_ticks: 0,
            next_sequence: 0,
            pending: BTreeMap::new(),
        }
    }
}

impl<T> SimNetwork<T> {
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
    }

    /// Queue a message from one node to another.
    pub fn send(&mut self, from: NodeId, to: NodeId, payload: T) -> bool {
        let Some(at) = self.tick.checked_add(u64::from(self.delay_ticks)) else {
            return false;
        };
        let sequence = self.next_sequence;
        let Some(next) = sequence.checked_add(1) else {
            return false;
        };
        self.next_sequence = next;
        self.pending
            .insert((at, sequence), Message { from, to, payload });
        true
    }

    /// Take the next available message.
    pub fn pop_ready(&mut self) -> Option<Message<T>> {
        let (&(scheduled, _), _) = self.pending.first_key_value()?;
        if scheduled > self.tick {
            return None;
        }
        self.pending.pop_first().map(|(_, message)| message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> NodeId {
        NodeId::new(id)
    }

    #[test]
    fn delivery_waits_for_its_scheduled_tick() {
        let mut net = SimNetwork::default();
        net.set_delay(3);
        assert!(net.send(node(1), node(2), 8));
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
}
