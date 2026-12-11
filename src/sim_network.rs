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
    next_sequence: u64,
    pending: BTreeMap<u64, Message<T>>,
}

impl<T> Default for SimNetwork<T> {
    fn default() -> Self {
        Self {
            next_sequence: 0,
            pending: BTreeMap::new(),
        }
    }
}

impl<T> SimNetwork<T> {
    /// Queue a message from one node to another.
    pub fn send(&mut self, from: NodeId, to: NodeId, payload: T) {
        let sequence = self.next_sequence;
        self.next_sequence = sequence.checked_add(1).expect("message sequence exhausted");
        self.pending.insert(sequence, Message { from, to, payload });
    }

    /// Take the next available message.
    pub fn pop_ready(&mut self) -> Option<Message<T>> {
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
