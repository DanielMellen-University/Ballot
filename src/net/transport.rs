//! Raft messages and client requests over TCP.
//!
//! A [`Transport`] listens on one address. Every connection that arrives
//! gets a reader thread that cuts the stream into frames, decodes them
//! and puts them in one inbox the node loop reads. Connections only carry
//! traffic one way: a node sends to a peer on a connection it opened
//! itself, and the peer's replies come back on the connection the peer
//! opened. Client connections are the exception, since a client waits for
//! its answer on the connection it asked on.

use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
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
    threads: Vec<JoinHandle<()>>,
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

    /// Waits up to `wait` for the next thing that arrived.
    pub fn recv_timeout(&self, wait: Duration) -> Option<Inbound> {
        self.inbox.recv_timeout(wait).ok()
    }

    /// Takes the next thing that already arrived, without waiting.
    pub fn try_recv(&self) -> Option<Inbound> {
        self.inbox.try_recv().ok()
    }

    /// Stops listening and waits for the transport's threads to finish.
    /// Connections that are open close within a poll interval.
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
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
}
