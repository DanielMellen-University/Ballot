//! A client that finds the leader, retries and never applies a write twice.

use super::Answer;
use super::cluster::{KvCluster, KvError, KvRequest, Poll, Ticket};
use crate::election::TIMEOUT_MAX;
use crate::log::{ClientId, ClientOp, RequestId};
use crate::types::NodeId;

/// Ticks a client waits on one node before it gives up on it and sends
/// the request somewhere else. Two full election timeouts, so a slow but
/// healthy commit is not abandoned too early.
pub const RETRY_TICKS: u64 = 2 * TIMEOUT_MAX;

#[derive(Debug)]
struct InFlight {
    request: KvRequest,
    ticket: Option<Ticket>,
    waited: u64,
}

/// One client of a [`KvCluster`].
///
/// The client keeps at most one request in flight and numbers its
/// requests 1, 2, 3 and so on. Every retry reuses the same number, so the
/// store applies each request once even when the log holds it twice.
///
/// It sends to the node it thinks leads. A follower answers with the
/// leader it knows and the client goes there. A node that does not answer
/// within [`RETRY_TICKS`], for example an old leader cut off from the
/// majority, is skipped for the next one in the list.
///
/// Gets go through the log like writes. An answer only comes back once a
/// majority has committed the get, so a cut-off old leader can never
/// answer with a value that a newer leader already replaced.
#[derive(Debug)]
pub struct KvClient {
    id: ClientId,
    nodes: Vec<NodeId>,
    target: NodeId,
    next_seq: u64,
    in_flight: Option<InFlight>,
}

impl KvClient {
    /// A client that knows the cluster's node ids and starts by asking
    /// the first one.
    ///
    /// # Panics
    ///
    /// If `nodes` is empty.
    pub fn new(id: ClientId, nodes: Vec<NodeId>) -> Self {
        let target = *nodes.first().expect("a client needs at least one node");
        Self {
            id,
            nodes,
            target,
            next_seq: 1,
            in_flight: None,
        }
    }

    pub fn id(&self) -> ClientId {
        self.id
    }

    /// The node the next send goes to.
    pub fn target(&self) -> NodeId {
        self.target
    }

    /// The request in flight, if any.
    pub fn in_flight(&self) -> Option<RequestId> {
        self.in_flight.as_ref().map(|f| f.request.id)
    }

    /// Start a request and return its id. Drive it with [`KvClient::step`].
    ///
    /// # Panics
    ///
    /// If a request is already in flight.
    pub fn begin(&mut self, op: ClientOp) -> RequestId {
        assert!(self.in_flight.is_none(), "one request at a time");
        let id = RequestId {
            client: self.id,
            seq: self.next_seq,
        };
        self.next_seq += 1;
        self.in_flight = Some(InFlight {
            request: KvRequest { id, op },
            ticket: None,
            waited: 0,
        });
        id
    }

    /// Move the request in flight along by one step: check on it, and send
    /// or resend it if needed. Returns the answer once it has committed.
    /// Call once per cluster tick.
    pub fn step(&mut self, cluster: &mut KvCluster) -> Option<Answer> {
        let flight = self.in_flight.as_mut()?;
        if let Some(ticket) = &flight.ticket {
            match cluster.poll(ticket) {
                Poll::Done(answer) => {
                    self.in_flight = None;
                    return Some(answer);
                }
                Poll::Lost => flight.ticket = None,
                Poll::Pending => {
                    flight.waited += 1;
                    if flight.waited < RETRY_TICKS {
                        return None;
                    }
                    flight.ticket = None;
                    self.target = next_after(&self.nodes, self.target);
                }
            }
        }
        // Follow at most one hint per node so a stale hint cannot loop.
        for _ in 0..self.nodes.len() {
            match cluster.submit(self.target, flight.request.clone()) {
                Ok(ticket) => {
                    flight.ticket = Some(ticket);
                    flight.waited = 0;
                    break;
                }
                Err(KvError::NotLeader {
                    leader_hint: Some(leader),
                }) if leader != self.target => self.target = leader,
                Err(_) => self.target = next_after(&self.nodes, self.target),
            }
        }
        // A single node may have answered already.
        let ticket = flight.ticket?;
        match cluster.poll(&ticket) {
            Poll::Done(answer) => {
                self.in_flight = None;
                Some(answer)
            }
            _ => None,
        }
    }

    /// Keep stepping and ticking until the request in flight answers.
    /// On timeout the request stays in flight and a later [`KvClient::wait`]
    /// picks it up again.
    pub fn wait(&mut self, cluster: &mut KvCluster, max_ticks: u64) -> Result<Answer, KvError> {
        let Some(id) = self.in_flight() else {
            panic!("no request in flight");
        };
        for _ in 0..max_ticks {
            if let Some(answer) = self.step(cluster) {
                return Ok(answer);
            }
            cluster.tick();
        }
        self.step(cluster).ok_or(KvError::TimedOut { id })
    }

    /// Read `key`. Linearizable: the answer reflects every write that
    /// finished before this call started.
    pub fn get(
        &mut self,
        cluster: &mut KvCluster,
        key: &[u8],
        max_ticks: u64,
    ) -> Result<Answer, KvError> {
        self.begin(ClientOp::Get { key: key.to_vec() });
        self.wait(cluster, max_ticks)
    }

    /// Set `key` to `value`. Returns the value it replaced.
    pub fn put(
        &mut self,
        cluster: &mut KvCluster,
        key: &[u8],
        value: &[u8],
        max_ticks: u64,
    ) -> Result<Answer, KvError> {
        self.begin(ClientOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        self.wait(cluster, max_ticks)
    }

    /// Remove `key`. Returns the value it removed.
    pub fn delete(
        &mut self,
        cluster: &mut KvCluster,
        key: &[u8],
        max_ticks: u64,
    ) -> Result<Answer, KvError> {
        self.begin(ClientOp::Delete { key: key.to_vec() });
        self.wait(cluster, max_ticks)
    }
}

fn next_after(nodes: &[NodeId], current: NodeId) -> NodeId {
    let at = nodes.iter().position(|&n| n == current).unwrap_or(0);
    nodes[(at + 1) % nodes.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(cluster: &KvCluster) -> KvClient {
        KvClient::new(ClientId::new(1), cluster.ids())
    }

    #[test]
    fn a_client_finds_the_leader_from_any_node() {
        let mut cluster = KvCluster::new(3, 5);
        let mut kv = client(&cluster);
        assert_eq!(kv.put(&mut cluster, b"k", b"v", 500), Ok(None));
        assert_eq!(Some(kv.target()), cluster.leader());
        assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(Some(b"v".to_vec())));
        assert_eq!(kv.in_flight(), None);
    }

    #[test]
    fn requests_are_numbered_in_order() {
        let mut cluster = KvCluster::new(1, 1);
        let mut kv = client(&cluster);
        assert_eq!(kv.begin(ClientOp::Get { key: b"a".to_vec() }).seq, 1);
        kv.wait(&mut cluster, 100).unwrap();
        assert_eq!(kv.begin(ClientOp::Get { key: b"a".to_vec() }).seq, 2);
    }

    #[test]
    fn a_timed_out_request_stays_in_flight_and_can_finish() {
        let mut cluster = KvCluster::new(3, 9);
        let mut kv = client(&cluster);
        for node in cluster.ids() {
            cluster.crash(node);
        }
        let err = kv.put(&mut cluster, b"k", b"v", 30).unwrap_err();
        let id = kv.in_flight().expect("still in flight");
        assert_eq!(err, KvError::TimedOut { id });
        for node in cluster.ids() {
            cluster.restart(node);
        }
        assert_eq!(kv.wait(&mut cluster, 500), Ok(None));
    }

    #[test]
    #[should_panic(expected = "one request at a time")]
    fn a_second_request_while_busy_panics() {
        let cluster = KvCluster::new(3, 1);
        let mut kv = client(&cluster);
        kv.begin(ClientOp::Get { key: b"a".to_vec() });
        kv.begin(ClientOp::Get { key: b"b".to_vec() });
    }

    #[test]
    fn next_after_wraps_around() {
        let nodes = [NodeId::new(1), NodeId::new(2), NodeId::new(3)];
        assert_eq!(next_after(&nodes, NodeId::new(3)), NodeId::new(1));
        assert_eq!(next_after(&nodes, NodeId::new(1)), NodeId::new(2));
    }
}
