//! Raft messages and client requests over TCP.
//!
//! A [`Transport`] listens on one address. Every connection that arrives
//! gets a reader thread that cuts the stream into frames, decodes them
//! and puts them in one inbox the node loop reads. Connections only carry
//! traffic one way: a node sends to a peer on a connection it opened
//! itself, and the peer's replies come back on the connection the peer
//! opened. Client connections are the exception, since a client waits for
//! its answer on the connection it asked on.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::frame::{FrameDecoder, write_frame};
use super::wire::{self, ClientReply, Frame};
use crate::kv::KvRequest;
use crate::raft::RaftMessage;
use crate::sim_network::Message;
use crate::types::NodeId;

/// Frames waiting in the inbox before new ones are dropped.
const INBOX_CAPACITY: usize = 4096;

/// Encoded frames waiting to go to one peer before new ones are dropped.
const PEER_QUEUE: usize = 1024;

/// Longest to wait for a peer to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// First wait after a failed connection. It doubles on each failure up to
/// [`RECONNECT_MAX`], and starts over once a connection works.
const RECONNECT_MIN: Duration = Duration::from_millis(100);

/// Longest wait between connection attempts.
const RECONNECT_MAX: Duration = Duration::from_millis(800);

/// How often idle threads look at the stop flag.
const POLL: Duration = Duration::from_millis(50);

/// How long a client connection waits for the node to answer before it
/// tells the client to retry.
const REPLY_WAIT: Duration = Duration::from_secs(5);

/// Longest a reply write may block on a client that stopped reading.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Something that arrived for the node loop to handle.
#[derive(Debug)]
pub enum Inbound {
    /// A Raft message from a peer.
    Raft(Message<RaftMessage>),
    /// A client request. Answer on `reply` and the transport writes it back
    /// to the client's connection.
    Request {
        request: KvRequest,
        reply: mpsc::Sender<ClientReply>,
    },
    /// A read of this node's applied state. Answer on `reply`.
    LocalRead {
        key: Vec<u8>,
        reply: mpsc::Sender<ClientReply>,
    },
}

/// The listening half of a node's network: accepts connections and
/// delivers what they send.
pub struct Transport {
    id: NodeId,
    local: SocketAddr,
    stop: Arc<AtomicBool>,
    inbox: Receiver<Inbound>,
    peers: BTreeMap<NodeId, Peer>,
    threads: Vec<JoinHandle<()>>,
}

/// The sending side of one peer.
struct Peer {
    queue: SyncSender<Vec<u8>>,
    connects: Arc<AtomicU64>,
}

/// What happened to a message handed to [`Transport::send`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendStatus {
    /// Queued for the peer. It can still be lost if the connection fails.
    Queued,
    /// Not queued: the peer is unknown or its queue is full. Raft treats
    /// this like any other lost message.
    Dropped,
}

impl Transport {
    /// Starts listening on `addr`. Port zero picks a free port, which
    /// [`Transport::local_addr`] reports.
    pub fn bind(id: NodeId, addr: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let local = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, inbox) = mpsc::sync_channel(INBOX_CAPACITY);
        let accept = {
            let stop = Arc::clone(&stop);
            thread::Builder::new()
                .name(format!("ballot-accept-{id}"))
                .spawn(move || accept_loop(id, listener, tx, stop))?
        };
        Ok(Self {
            id,
            local,
            stop,
            inbox,
            peers: BTreeMap::new(),
            threads: vec![accept],
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The address the transport listens on.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Starts sending to peer `peer` at `addr`. A thread connects to it,
    /// reconnects when the connection breaks and sends what is queued.
    /// Adding the same peer again replaces its address.
    pub fn add_peer(&mut self, peer: NodeId, addr: SocketAddr) -> io::Result<()> {
        let (tx, queue) = mpsc::sync_channel(PEER_QUEUE);
        let stop = Arc::clone(&self.stop);
        let connects = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&connects);
        let sender = thread::Builder::new()
            .name(format!("ballot-send-{}-{peer}", self.id))
            .spawn(move || send_loop(addr, queue, stop, counter))?;
        self.peers.insert(
            peer,
            Peer {
                queue: tx,
                connects,
            },
        );
        self.threads.push(sender);
        Ok(())
    }

    /// Queues a message for its recipient. Never blocks.
    pub fn send(&self, message: Message<RaftMessage>) -> SendStatus {
        let Some(peer) = self.peers.get(&message.to) else {
            return SendStatus::Dropped;
        };
        match peer.queue.try_send(wire::encode(&Frame::Raft(message))) {
            Ok(()) => SendStatus::Queued,
            Err(_) => SendStatus::Dropped,
        }
    }

    /// How many connections the sender for `peer` has opened, counting the
    /// first. Zero if it never got through or the peer is unknown.
    pub fn connections(&self, peer: NodeId) -> u64 {
        self.peers
            .get(&peer)
            .map_or(0, |peer| peer.connects.load(Ordering::SeqCst))
    }

    /// Waits up to `wait` for the next thing that arrived.
    pub fn recv_timeout(&self, wait: Duration) -> Option<Inbound> {
        self.inbox.recv_timeout(wait).ok()
    }

    /// Takes the next thing that already arrived, without waiting.
    pub fn try_recv(&self) -> Option<Inbound> {
        self.inbox.try_recv().ok()
    }

    /// Stops listening and waits for the transport's threads to finish.
    /// Connections that are open close within a poll interval. Dropping
    /// the transport does the same, and calling this twice is fine.
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// Sends queued frames to one peer until the transport stops.
///
/// When the connection breaks it connects again, waiting longer after each
/// failure. Frames queued while the peer is unreachable are thrown away
/// instead of piling up: Raft resends what matters, and an old vote
/// request delivered after a long outage helps nobody.
fn send_loop(
    addr: SocketAddr,
    queue: Receiver<Vec<u8>>,
    stop: Arc<AtomicBool>,
    connects: Arc<AtomicU64>,
) {
    let mut delay = RECONNECT_MIN;
    while !stop.load(Ordering::SeqCst) {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(stream) if is_self_connection(&stream) => {
                // Connecting to a local port nobody listens on can loop back
                // to the connecting socket itself. It would hold the peer's
                // port and keep the peer from starting there.
                drop(stream);
                sleep_unless_stopped(delay, &stop);
                delay = (delay * 2).min(RECONNECT_MAX);
            }
            Ok(stream) => {
                connects.fetch_add(1, Ordering::SeqCst);
                delay = RECONNECT_MIN;
                if pump(stream, &queue, &stop).is_ok() {
                    return;
                }
            }
            Err(_) => {
                while queue.try_recv().is_ok() {}
                sleep_unless_stopped(delay, &stop);
                delay = (delay * 2).min(RECONNECT_MAX);
            }
        }
    }
}

/// True when a socket ended up connected to its own address.
fn is_self_connection(stream: &TcpStream) -> bool {
    matches!((stream.local_addr(), stream.peer_addr()), (Ok(local), Ok(peer)) if local == peer)
}

/// Sleeps for `total` but wakes early when the transport stops.
fn sleep_unless_stopped(total: Duration, stop: &AtomicBool) {
    let mut left = total;
    while !left.is_zero() && !stop.load(Ordering::SeqCst) {
        let step = left.min(POLL);
        thread::sleep(step);
        left -= step;
    }
}

/// Writes queued frames to one connection. Returns an error when the
/// connection breaks, and Ok when there is nothing left to send for good.
fn pump(mut stream: TcpStream, queue: &Receiver<Vec<u8>>, stop: &AtomicBool) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    while !stop.load(Ordering::SeqCst) {
        match queue.recv_timeout(POLL) {
            Ok(frame) => write_frame(&mut stream, &frame)?,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Ok(()),
        }
    }
    Ok(())
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn accept_loop(
    id: NodeId,
    listener: TcpListener,
    inbox: SyncSender<Inbound>,
    stop: Arc<AtomicBool>,
) {
    while !stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                let inbox = inbox.clone();
                let stop = Arc::clone(&stop);
                let _ = thread::Builder::new()
                    .name(format!("ballot-conn-{id}"))
                    .spawn(move || read_loop(id, stream, inbox, stop));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(_) => thread::sleep(POLL),
        }
    }
}

/// Reads frames off one connection until it closes, sends bad data or the
/// transport stops.
fn read_loop(id: NodeId, mut stream: TcpStream, inbox: SyncSender<Inbound>, stop: Arc<AtomicBool>) {
    if stream.set_nonblocking(false).is_err()
        || stream.set_read_timeout(Some(POLL)).is_err()
        || stream.set_write_timeout(Some(WRITE_TIMEOUT)).is_err()
    {
        return;
    }
    let _ = stream.set_nodelay(true);
    let mut decoder = FrameDecoder::new();
    let mut buf = [0u8; 16 * 1024];
    while !stop.load(Ordering::SeqCst) {
        match stream.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => decoder.push(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => return,
        }
        loop {
            let payload = match decoder.next_frame() {
                Ok(Some(payload)) => payload,
                Ok(None) => break,
                Err(_) => return,
            };
            let Ok(frame) = wire::decode(&payload) else {
                return;
            };
            if !handle_frame(id, frame, &mut stream, &inbox) {
                return;
            }
        }
    }
}

/// Passes one frame to the node. False when the connection should close.
fn handle_frame(
    id: NodeId,
    frame: Frame,
    stream: &mut TcpStream,
    inbox: &SyncSender<Inbound>,
) -> bool {
    match frame {
        Frame::Raft(message) => {
            if message.to != id {
                return true;
            }
            match inbox.try_send(Inbound::Raft(message)) {
                Ok(()) | Err(TrySendError::Full(_)) => true,
                Err(TrySendError::Disconnected(_)) => false,
            }
        }
        Frame::Request(request) => ask(stream, inbox, |reply| Inbound::Request { request, reply }),
        Frame::LocalRead(key) => ask(stream, inbox, |reply| Inbound::LocalRead { key, reply }),
        Frame::Reply(_) => false,
    }
}

/// Hands the node a client question and writes its answer back.
fn ask(
    stream: &mut TcpStream,
    inbox: &SyncSender<Inbound>,
    question: impl FnOnce(mpsc::Sender<ClientReply>) -> Inbound,
) -> bool {
    let (reply, answer) = mpsc::channel();
    let reply = match inbox.try_send(question(reply)) {
        Ok(()) => answer
            .recv_timeout(REPLY_WAIT)
            .unwrap_or(ClientReply::Retry),
        Err(TrySendError::Full(_)) => ClientReply::Retry,
        Err(TrySendError::Disconnected(_)) => return false,
    };
    write_frame(stream, &wire::encode(&Frame::Reply(reply))).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::election::RequestVote;
    use crate::log::{ClientId, ClientOp, RequestId};
    use crate::types::{LogIndex, Term};
    use std::io::Write;

    fn any_port() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    fn vote_from(from: u64, to: u64) -> Message<RaftMessage> {
        Message {
            from: NodeId::new(from),
            to: NodeId::new(to),
            payload: RaftMessage::RequestVote(RequestVote {
                term: Term::new(2),
                candidate: NodeId::new(from),
                last_log_index: LogIndex::ZERO,
                last_log_term: Term::ZERO,
            }),
        }
    }

    fn wire_bytes(frame: &Frame) -> Vec<u8> {
        let mut out = Vec::new();
        write_frame(&mut out, &wire::encode(frame)).unwrap();
        out
    }

    fn expect_raft(transport: &Transport) -> Message<RaftMessage> {
        match transport.recv_timeout(Duration::from_secs(5)) {
            Some(Inbound::Raft(message)) => message,
            other => panic!("expected a raft message, got {other:?}"),
        }
    }

    fn pair() -> (Transport, Transport) {
        let mut a = Transport::bind(NodeId::new(1), any_port()).unwrap();
        let mut b = Transport::bind(NodeId::new(2), any_port()).unwrap();
        a.add_peer(NodeId::new(2), b.local_addr()).unwrap();
        b.add_peer(NodeId::new(1), a.local_addr()).unwrap();
        (a, b)
    }

    #[test]
    fn two_transports_exchange_messages() {
        let (mut a, mut b) = pair();
        assert_eq!(a.send(vote_from(1, 2)), SendStatus::Queued);
        assert_eq!(expect_raft(&b), vote_from(1, 2));
        assert_eq!(b.send(vote_from(2, 1)), SendStatus::Queued);
        assert_eq!(expect_raft(&a), vote_from(2, 1));
        a.shutdown();
        b.shutdown();
    }

    #[test]
    fn messages_to_one_peer_keep_their_order() {
        let (mut a, mut b) = pair();
        for term in 1..=50u64 {
            let mut message = vote_from(1, 2);
            if let RaftMessage::RequestVote(vote) = &mut message.payload {
                vote.term = Term::new(term);
            }
            assert_eq!(a.send(message), SendStatus::Queued);
        }
        for term in 1..=50u64 {
            match expect_raft(&b).payload {
                RaftMessage::RequestVote(vote) => assert_eq!(vote.term, Term::new(term)),
                other => panic!("unexpected {other:?}"),
            }
        }
        a.shutdown();
        b.shutdown();
    }

    #[test]
    fn a_message_to_an_unknown_peer_is_dropped() {
        let mut a = Transport::bind(NodeId::new(1), any_port()).unwrap();
        assert_eq!(a.send(vote_from(1, 7)), SendStatus::Dropped);
        a.shutdown();
    }

    #[test]
    fn a_sender_waits_for_a_peer_that_starts_late() {
        let first = TcpListener::bind(any_port()).unwrap();
        let addr = first.local_addr().unwrap();
        drop(first);
        let mut a = Transport::bind(NodeId::new(1), any_port()).unwrap();
        a.add_peer(NodeId::new(2), addr).unwrap();
        let mut b = bind_again(NodeId::new(2), addr);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let got = loop {
            a.send(vote_from(1, 2));
            if let Some(Inbound::Raft(message)) = b.recv_timeout(Duration::from_millis(100)) {
                break message;
            }
            assert!(std::time::Instant::now() < deadline, "never connected");
        };
        assert_eq!(got, vote_from(1, 2));
        a.shutdown();
        b.shutdown();
    }

    /// Binds `addr`, which may take a moment to free up after a close.
    fn bind_again(id: NodeId, addr: SocketAddr) -> Transport {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match Transport::bind(id, addr) {
                Ok(transport) => return transport,
                Err(e) => assert!(std::time::Instant::now() < deadline, "bind failed: {e}"),
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    #[test]
    fn a_peer_that_restarts_is_reached_again() {
        let (mut a, mut b) = pair();
        let b_addr = b.local_addr();
        a.send(vote_from(1, 2));
        expect_raft(&b);
        assert_eq!(a.connections(NodeId::new(2)), 1);
        b.shutdown();
        drop(b);
        let mut b = bind_again(NodeId::new(2), b_addr);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            a.send(vote_from(1, 2));
            if let Some(Inbound::Raft(message)) = b.recv_timeout(Duration::from_millis(100)) {
                assert_eq!(message, vote_from(1, 2));
                break;
            }
            assert!(std::time::Instant::now() < deadline, "never reconnected");
        }
        assert!(a.connections(NodeId::new(2)) >= 2);
        a.shutdown();
        b.shutdown();
    }

    #[test]
    fn messages_queued_for_a_down_peer_are_not_replayed_later() {
        let first = TcpListener::bind(any_port()).unwrap();
        let addr = first.local_addr().unwrap();
        drop(first);
        let mut a = Transport::bind(NodeId::new(1), any_port()).unwrap();
        a.add_peer(NodeId::new(2), addr).unwrap();
        for _ in 0..10 {
            a.send(vote_from(1, 2));
        }
        thread::sleep(Duration::from_millis(500));
        let mut b = bind_again(NodeId::new(2), addr);
        let mut fresh = vote_from(1, 2);
        fresh.from = NodeId::new(5);
        a.send(fresh.clone());
        assert_eq!(expect_raft(&b), fresh);
        a.shutdown();
        b.shutdown();
    }

    #[test]
    fn a_full_queue_drops_messages_instead_of_blocking() {
        let first = TcpListener::bind(any_port()).unwrap();
        let addr = first.local_addr().unwrap();
        drop(first);
        let mut a = Transport::bind(NodeId::new(1), any_port()).unwrap();
        a.add_peer(NodeId::new(2), addr).unwrap();
        let dropped = (0..20_000)
            .filter(|_| a.send(vote_from(1, 2)) == SendStatus::Dropped)
            .count();
        assert!(dropped > 0);
        a.shutdown();
    }

    #[test]
    fn an_ordinary_connection_is_not_a_self_connection() {
        let listener = TcpListener::bind(any_port()).unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        assert!(!is_self_connection(&stream));
    }

    #[test]
    fn a_raw_connection_delivers_a_message() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut stream = TcpStream::connect(transport.local_addr()).unwrap();
        stream
            .write_all(&wire_bytes(&Frame::Raft(vote_from(1, 2))))
            .unwrap();
        assert_eq!(expect_raft(&transport), vote_from(1, 2));
        transport.shutdown();
    }

    #[test]
    fn a_message_written_a_byte_at_a_time_still_arrives_whole() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut stream = TcpStream::connect(transport.local_addr()).unwrap();
        stream.set_nodelay(true).unwrap();
        for byte in wire_bytes(&Frame::Raft(vote_from(1, 2))) {
            stream.write_all(&[byte]).unwrap();
            stream.flush().unwrap();
        }
        assert_eq!(expect_raft(&transport), vote_from(1, 2));
        transport.shutdown();
    }

    #[test]
    fn several_messages_in_one_write_arrive_in_order() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut stream = TcpStream::connect(transport.local_addr()).unwrap();
        let mut batch = Vec::new();
        for from in [1, 3, 4] {
            batch.extend(wire_bytes(&Frame::Raft(vote_from(from, 2))));
        }
        stream.write_all(&batch).unwrap();
        for from in [1, 3, 4] {
            assert_eq!(expect_raft(&transport), vote_from(from, 2));
        }
        transport.shutdown();
    }

    #[test]
    fn a_message_for_another_node_is_ignored() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut stream = TcpStream::connect(transport.local_addr()).unwrap();
        stream
            .write_all(&wire_bytes(&Frame::Raft(vote_from(1, 9))))
            .unwrap();
        stream
            .write_all(&wire_bytes(&Frame::Raft(vote_from(1, 2))))
            .unwrap();
        assert_eq!(expect_raft(&transport), vote_from(1, 2));
        transport.shutdown();
    }

    #[test]
    fn garbage_closes_that_connection_but_not_the_listener() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut bad = TcpStream::connect(transport.local_addr()).unwrap();
        bad.write_all(&[3, 0, 0, 0, 99, 99, 99]).unwrap();
        let mut rest = Vec::new();
        bad.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(bad.read_to_end(&mut rest).unwrap(), 0, "server hung up");
        let mut good = TcpStream::connect(transport.local_addr()).unwrap();
        good.write_all(&wire_bytes(&Frame::Raft(vote_from(1, 2))))
            .unwrap();
        assert_eq!(expect_raft(&transport), vote_from(1, 2));
        transport.shutdown();
    }

    #[test]
    fn an_oversized_length_closes_the_connection() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut bad = TcpStream::connect(transport.local_addr()).unwrap();
        bad.write_all(&u32::MAX.to_le_bytes()).unwrap();
        bad.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut rest = Vec::new();
        assert_eq!(bad.read_to_end(&mut rest).unwrap(), 0);
        transport.shutdown();
    }

    #[test]
    fn a_reply_frame_from_a_client_is_not_accepted() {
        let mut transport = Transport::bind(NodeId::new(2), any_port()).unwrap();
        let mut bad = TcpStream::connect(transport.local_addr()).unwrap();
        bad.write_all(&wire_bytes(&Frame::Reply(ClientReply::Retry)))
            .unwrap();
        bad.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut rest = Vec::new();
        assert_eq!(bad.read_to_end(&mut rest).unwrap(), 0);
        transport.shutdown();
    }

    fn roundtrip(stream: &mut TcpStream, frame: &Frame) -> Frame {
        stream.write_all(&wire_bytes(frame)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let payload = crate::net::frame::read_frame(stream).unwrap().unwrap();
        wire::decode(&payload).unwrap()
    }

    fn put_request(seq: u64) -> KvRequest {
        KvRequest {
            id: RequestId {
                client: ClientId::new(7),
                seq,
            },
            op: ClientOp::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        }
    }

    #[test]
    fn a_client_request_gets_the_nodes_reply_on_its_connection() {
        let mut transport = Transport::bind(NodeId::new(1), any_port()).unwrap();
        let mut client = TcpStream::connect(transport.local_addr()).unwrap();
        let answer = thread::spawn(move || {
            let reply = roundtrip(&mut client, &Frame::Request(put_request(1)));
            let second = roundtrip(&mut client, &Frame::Request(put_request(2)));
            (reply, second)
        });
        for seq in 1..=2 {
            match transport.recv_timeout(Duration::from_secs(5)) {
                Some(Inbound::Request { request, reply }) => {
                    assert_eq!(request, put_request(seq));
                    reply
                        .send(ClientReply::Done(Some(vec![seq as u8])))
                        .unwrap();
                }
                other => panic!("expected a request, got {other:?}"),
            }
        }
        let (first, second) = answer.join().unwrap();
        assert_eq!(first, Frame::Reply(ClientReply::Done(Some(vec![1]))));
        assert_eq!(second, Frame::Reply(ClientReply::Done(Some(vec![2]))));
        transport.shutdown();
    }

    #[test]
    fn a_local_read_is_answered_with_whatever_the_node_says() {
        let mut transport = Transport::bind(NodeId::new(1), any_port()).unwrap();
        let mut client = TcpStream::connect(transport.local_addr()).unwrap();
        let asker = thread::spawn(move || roundtrip(&mut client, &Frame::LocalRead(b"k".to_vec())));
        match transport.recv_timeout(Duration::from_secs(5)) {
            Some(Inbound::LocalRead { key, reply }) => {
                assert_eq!(key, b"k");
                reply
                    .send(ClientReply::NotLeader {
                        leader: Some(NodeId::new(3)),
                    })
                    .unwrap();
            }
            other => panic!("expected a local read, got {other:?}"),
        }
        assert_eq!(
            asker.join().unwrap(),
            Frame::Reply(ClientReply::NotLeader {
                leader: Some(NodeId::new(3))
            })
        );
        transport.shutdown();
    }

    #[test]
    fn a_request_the_node_abandons_is_told_to_retry() {
        let mut transport = Transport::bind(NodeId::new(1), any_port()).unwrap();
        let mut client = TcpStream::connect(transport.local_addr()).unwrap();
        let asker = thread::spawn(move || roundtrip(&mut client, &Frame::Request(put_request(1))));
        match transport.recv_timeout(Duration::from_secs(5)) {
            Some(Inbound::Request { reply, .. }) => drop(reply),
            other => panic!("expected a request, got {other:?}"),
        }
        assert_eq!(asker.join().unwrap(), Frame::Reply(ClientReply::Retry));
        transport.shutdown();
    }

    #[test]
    fn dropping_a_transport_frees_its_port_and_closes_connections() {
        let transport = Transport::bind(NodeId::new(1), any_port()).unwrap();
        let addr = transport.local_addr();
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .write_all(&wire_bytes(&Frame::LocalRead(Vec::new())))
            .unwrap();
        drop(transport);
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest);
        assert!(
            TcpStream::connect(addr).is_err(),
            "nothing listens any more"
        );
        bind_again(NodeId::new(1), addr).shutdown();
    }

    #[test]
    fn shutting_down_twice_is_harmless() {
        let mut transport = Transport::bind(NodeId::new(1), any_port()).unwrap();
        transport.shutdown();
        transport.shutdown();
    }
}
