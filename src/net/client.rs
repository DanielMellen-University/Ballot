//! A client that talks to a cluster over TCP.
//!
//! [`TcpClient`] sends one request at a time. It follows a "not the leader"
//! reply to the leader it names, tries the next node when one does not
//! answer, and keeps the same request id across retries so the store
//! applies the request once however many times it was sent.

use std::fmt;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use super::frame::{read_frame, write_frame};
use super::wire::{self, ClientReply, Frame};
use crate::kv::KvRequest;
use crate::log::{ClientId, ClientOp, RequestId};
use crate::types::NodeId;

/// Longest to wait for a node to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Longest to wait for a node's answer on one attempt. A node answers
/// within its own request timeout, so this only catches a node that hangs.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);

/// Pause before trying a node again after a failed attempt.
const RETRY_PAUSE: Duration = Duration::from_millis(30);

/// Why a request got no answer.
#[derive(Debug)]
pub enum ClientError {
    /// No node answered before the deadline. The request may still commit.
    TimedOut { last: Option<io::Error> },
    /// A node sent something that is not an answer.
    BadReply(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut { last: Some(err) } => write!(f, "no node answered in time: {err}"),
            Self::TimedOut { last: None } => f.write_str("no node answered in time"),
            Self::BadReply(what) => write!(f, "unexpected reply: {what}"),
        }
    }
}

impl std::error::Error for ClientError {}

/// A key-value client for a cluster of Ballot nodes.
#[derive(Debug)]
pub struct TcpClient {
    id: ClientId,
    nodes: Vec<(NodeId, SocketAddr)>,
    target: usize,
    next_seq: u64,
    deadline: Duration,
}

impl TcpClient {
    /// A client that knows every node's id and address and starts with the
    /// first one.
    ///
    /// # Panics
    ///
    /// If `nodes` is empty.
    pub fn new(id: ClientId, nodes: Vec<(NodeId, SocketAddr)>) -> Self {
        assert!(!nodes.is_empty(), "a client needs at least one node");
        Self {
            id,
            nodes,
            target: 0,
            next_seq: 1,
            deadline: Duration::from_secs(15),
        }
    }

    /// Sets how long a request keeps trying before it gives up.
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Sets `key` to `value`. Returns the value it replaced, if any.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        self.run(ClientOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })
    }

    /// Reads `key` from the leader, after the leader confirms it still
    /// leads.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        self.run(ClientOp::Get { key: key.to_vec() })
    }

    /// Removes `key`. Returns the value it removed, if any.
    pub fn delete(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        self.run(ClientOp::Delete { key: key.to_vec() })
    }

    /// Reads `key` from one node's own applied state. The node may lag the
    /// leader, so this can return an old value. Makes one attempt.
    pub fn local_get(&self, node: NodeId, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        let addr = self
            .nodes
            .iter()
            .find(|(id, _)| *id == node)
            .map(|(_, addr)| *addr)
            .ok_or_else(|| ClientError::BadReply(format!("{node} is not in the node list")))?;
        match exchange(addr, &Frame::LocalRead(key.to_vec())) {
            Ok(Frame::Reply(ClientReply::Done(value))) => Ok(value),
            Ok(other) => Err(ClientError::BadReply(format!("{other:?}"))),
            Err(err) => Err(ClientError::TimedOut { last: Some(err) }),
        }
    }

    fn run(&mut self, op: ClientOp) -> Result<Option<Vec<u8>>, ClientError> {
        let request = KvRequest {
            id: RequestId {
                client: self.id,
                seq: self.next_seq,
            },
            op,
        };
        self.next_seq += 1;
        let give_up = Instant::now() + self.deadline;
        let mut last = None;
        while Instant::now() < give_up {
            let addr = self.nodes[self.target].1;
            match exchange(addr, &Frame::Request(request.clone())) {
                Ok(Frame::Reply(ClientReply::Done(answer))) => return Ok(answer),
                Ok(Frame::Reply(ClientReply::NotLeader {
                    leader: Some(leader),
                })) if self.go_to(leader) => {}
                Ok(Frame::Reply(ClientReply::NotLeader { .. } | ClientReply::Retry)) => {
                    self.target = (self.target + 1) % self.nodes.len();
                    thread::sleep(RETRY_PAUSE);
                }
                Ok(other) => return Err(ClientError::BadReply(format!("{other:?}"))),
                Err(err) => {
                    last = Some(err);
                    self.target = (self.target + 1) % self.nodes.len();
                    thread::sleep(RETRY_PAUSE);
                }
            }
        }
        Err(ClientError::TimedOut { last })
    }

    /// Points the client at `leader`. False if it is not a known node, or
    /// the client is already pointed there.
    fn go_to(&mut self, leader: NodeId) -> bool {
        match self.nodes.iter().position(|(id, _)| *id == leader) {
            Some(at) if at != self.target => {
                self.target = at;
                true
            }
            _ => false,
        }
    }
}

/// Sends one frame on a new connection and reads one frame back.
fn exchange(addr: SocketAddr, frame: &Frame) -> io::Result<Frame> {
    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(ATTEMPT_TIMEOUT))?;
    stream.set_write_timeout(Some(ATTEMPT_TIMEOUT))?;
    write_frame(&mut stream, &wire::encode(frame))?;
    let payload = read_frame(&mut stream)?.ok_or(io::ErrorKind::UnexpectedEof)?;
    wire::decode(&payload).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    type Script = dyn Fn(usize, &Frame) -> Option<ClientReply> + Send + Sync;

    /// A listener that answers each request with what `script` says, given
    /// how many requests it has seen. `None` closes the connection instead.
    struct Fake {
        addr: SocketAddr,
        seen: Arc<Mutex<Vec<Frame>>>,
    }

    impl Fake {
        fn start(script: Box<Script>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let log = Arc::clone(&seen);
            thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let Ok(Some(payload)) = read_frame(&mut stream) else {
                        continue;
                    };
                    let frame = wire::decode(&payload).unwrap();
                    let count = {
                        let mut seen = log.lock().unwrap();
                        seen.push(frame.clone());
                        seen.len()
                    };
                    if let Some(reply) = script(count, &frame) {
                        let _ = write_frame(&mut stream, &wire::encode(&Frame::Reply(reply)));
                    }
                }
            });
            Self { addr, seen }
        }

        fn requests(&self) -> Vec<Frame> {
            self.seen.lock().unwrap().clone()
        }
    }

    fn id(n: u64) -> NodeId {
        NodeId::new(n)
    }

    fn client(nodes: &[(u64, &Fake)]) -> TcpClient {
        TcpClient::new(
            ClientId::new(5),
            nodes.iter().map(|(n, f)| (id(*n), f.addr)).collect(),
        )
        .with_deadline(Duration::from_secs(5))
    }

    #[test]
    fn a_put_returns_the_nodes_answer() {
        let node = Fake::start(Box::new(|_, _| {
            Some(ClientReply::Done(Some(b"old".to_vec())))
        }));
        let mut client = client(&[(1, &node)]);
        assert_eq!(client.put(b"k", b"v").unwrap(), Some(b"old".to_vec()));
        match &node.requests()[..] {
            [Frame::Request(request)] => {
                assert_eq!(request.id.client, ClientId::new(5));
                assert_eq!(request.id.seq, 1);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_follower_sends_the_client_to_the_leader() {
        let leader = Fake::start(Box::new(|_, _| Some(ClientReply::Done(None))));
        let leader_id = id(2);
        let follower = Fake::start(Box::new(move |_, _| {
            Some(ClientReply::NotLeader {
                leader: Some(leader_id),
            })
        }));
        let mut client = client(&[(1, &follower), (2, &leader)]);
        assert_eq!(client.get(b"k").unwrap(), None);
        assert_eq!(follower.requests().len(), 1);
        assert_eq!(leader.requests().len(), 1);
        // The client stays on the leader for the next request.
        client.delete(b"k").unwrap();
        assert_eq!(follower.requests().len(), 1);
        assert_eq!(leader.requests().len(), 2);
    }

    #[test]
    fn a_retry_keeps_the_request_id_and_the_next_request_gets_a_new_one() {
        let node = Fake::start(Box::new(|count, _| match count {
            1 => None,
            2 => Some(ClientReply::Retry),
            _ => Some(ClientReply::Done(None)),
        }));
        let mut client = client(&[(1, &node)]);
        client.put(b"k", b"v").unwrap();
        client.put(b"k", b"w").unwrap();
        let ids: Vec<RequestId> = node
            .requests()
            .into_iter()
            .map(|frame| match frame {
                Frame::Request(request) => request.id,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(ids.len(), 4);
        assert_eq!(ids[0], ids[1]);
        assert_eq!(ids[1], ids[2]);
        assert_eq!(ids[3].seq, ids[0].seq + 1);
    }

    #[test]
    fn a_dead_node_is_skipped() {
        let dead = TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_addr = dead.local_addr().unwrap();
        drop(dead);
        let live = Fake::start(Box::new(|_, _| Some(ClientReply::Done(None))));
        let mut client = TcpClient::new(
            ClientId::new(1),
            vec![(id(1), dead_addr), (id(2), live.addr)],
        );
        assert_eq!(client.put(b"k", b"v").unwrap(), None);
    }

    #[test]
    fn with_no_answer_the_request_times_out() {
        let node = Fake::start(Box::new(|_, _| Some(ClientReply::Retry)));
        let mut client = client(&[(1, &node)]).with_deadline(Duration::from_millis(300));
        assert!(matches!(
            client.put(b"k", b"v"),
            Err(ClientError::TimedOut { .. })
        ));
    }

    #[test]
    fn a_local_read_asks_one_node_only() {
        let node = Fake::start(Box::new(|_, frame| match frame {
            Frame::LocalRead(key) => Some(ClientReply::Done(Some(key.clone()))),
            _ => None,
        }));
        let client = client(&[(1, &node)]);
        assert_eq!(
            client.local_get(id(1), b"abc").unwrap(),
            Some(b"abc".to_vec())
        );
        assert!(matches!(
            client.local_get(id(9), b"abc"),
            Err(ClientError::BadReply(_))
        ));
    }
}
