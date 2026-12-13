use std::collections::BTreeMap;

use ballot::{
    consensus::Role,
    kv::{KvClient, KvCluster, KvError, KvRequest, Poll, Ticket},
    log::{ClientId, ClientOp, Command, RequestId},
    types::NodeId,
};

fn client(n: u64, nodes: Vec<NodeId>) -> KvClient {
    KvClient::new(ClientId::new(n), nodes)
}

fn req(client: u64, seq: u64, op: ClientOp) -> KvRequest {
    KvRequest {
        id: RequestId {
            client: ClientId::new(client),
            seq,
        },
        op,
    }
}

fn some(value: &str) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

fn ticks(cluster: &mut KvCluster, n: u64) {
    for _ in 0..n {
        cluster.tick();
    }
}

fn elect(cluster: &mut KvCluster) -> NodeId {
    for _ in 0..500 {
        if let Some(leader) = cluster.leader() {
            return leader;
        }
        cluster.tick();
    }
    panic!("no leader");
}

/// Wait for a ticket to leave `Pending`.
fn settle(cluster: &mut KvCluster, ticket: &Ticket, max: u64) -> Poll {
    for _ in 0..max {
        match cluster.poll(ticket) {
            Poll::Pending => cluster.tick(),
            other => return other,
        }
    }
    cluster.poll(ticket)
}

/// Submit to `to`, following leader hints and skipping down nodes, until
/// a leader takes it.
fn submit(cluster: &mut KvCluster, mut to: NodeId, request: &KvRequest) -> Ticket {
    let ids = cluster.ids();
    for attempt in 0..500 {
        match cluster.submit(to, request.clone()) {
            Ok(ticket) => return ticket,
            Err(KvError::NotLeader {
                leader_hint: Some(leader),
            }) if !cluster.is_down(leader) && leader != to => to = leader,
            Err(_) => {
                cluster.tick();
                to = ids[attempt % ids.len()];
            }
        }
    }
    panic!("no node took {request:?}");
}

/// How many committed entries on `node` carry request `id`.
fn copies(cluster: &KvCluster, node: NodeId, id: RequestId) -> usize {
    cluster
        .raft()
        .node(node)
        .unwrap()
        .applied()
        .iter()
        .filter(|e| matches!(&e.command, Command::Client { id: got, .. } if *got == id))
        .count()
}

#[test]
fn put_get_delete_and_overwrite() {
    let mut cluster = KvCluster::new(3, 1);
    let mut kv = client(1, cluster.ids());
    assert_eq!(kv.get(&mut cluster, b"k", 500), Ok(None), "missing key");
    assert_eq!(kv.put(&mut cluster, b"k", b"1", 100), Ok(None));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("1")));
    assert_eq!(kv.put(&mut cluster, b"k", b"2", 100), Ok(some("1")));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("2")));
    assert_eq!(kv.delete(&mut cluster, b"k", 100), Ok(some("2")));
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(None));
    assert_eq!(kv.delete(&mut cluster, b"k", 100), Ok(None), "delete twice");
    assert_eq!(kv.get(&mut cluster, b"other", 100), Ok(None));
}

#[test]
fn a_sequential_history_matches_a_plain_map() {
    for size in [1, 3, 5] {
        let mut cluster = KvCluster::new(size, 11);
        let mut kv = client(1, cluster.ids());
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for i in 0u64..60 {
            let key = [b'a' + (i * 7 % 5) as u8];
            let value = i.to_string().into_bytes();
            let (got, want) = match i % 3 {
                0 => (
                    kv.put(&mut cluster, &key, &value, 300),
                    model.insert(key.to_vec(), value),
                ),
                1 => (
                    kv.get(&mut cluster, &key, 300),
                    model.get(&key[..]).cloned(),
                ),
                _ => (kv.delete(&mut cluster, &key, 300), model.remove(&key[..])),
            };
            assert_eq!(got, Ok(want), "size {size} step {i}");
        }
        ticks(&mut cluster, 20);
        for node in cluster.ids() {
            let store = cluster.store(node).unwrap();
            let pairs: Vec<(Vec<u8>, Vec<u8>)> = store
                .pairs()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            let want: Vec<(Vec<u8>, Vec<u8>)> = model.clone().into_iter().collect();
            assert_eq!(pairs, want, "size {size}: {node} holds the same data");
        }
    }
}

#[test]
fn committed_puts_show_up_in_get_from_every_client() {
    let mut cluster = KvCluster::new(5, 3);
    let mut writer = client(1, cluster.ids());
    let mut reader = client(2, cluster.ids().into_iter().rev().collect());
    writer.put(&mut cluster, b"x", b"from 1", 500).unwrap();
    assert_eq!(reader.get(&mut cluster, b"x", 300), Ok(some("from 1")));
    reader.put(&mut cluster, b"x", b"from 2", 300).unwrap();
    assert_eq!(writer.get(&mut cluster, b"x", 300), Ok(some("from 2")));
}

#[test]
fn a_follower_returns_the_leader_and_the_client_follows_it() {
    let mut cluster = KvCluster::new(5, 8);
    let leader = elect(&mut cluster);
    ticks(&mut cluster, 10);
    for follower in cluster.ids().into_iter().filter(|&n| n != leader) {
        let refused = cluster.submit(follower, req(9, 1, ClientOp::Get { key: b"k".to_vec() }));
        assert_eq!(
            refused,
            Err(KvError::NotLeader {
                leader_hint: Some(leader)
            }),
            "{follower} names the leader"
        );
        // A client that only knows this follower still gets through.
        let mut kv = client(follower.get() + 10, vec![follower]);
        assert_eq!(kv.target(), follower);
        kv.put(&mut cluster, b"k", b"v", 100).unwrap();
        assert_eq!(kv.target(), leader, "redirected to the leader");
    }
}

#[test]
fn a_client_finds_the_new_leader_after_a_crash() {
    let mut cluster = KvCluster::new(3, 21);
    let mut kv = client(1, cluster.ids());
    kv.put(&mut cluster, b"k", b"1", 500).unwrap();
    let old = cluster.leader().unwrap();
    assert_eq!(kv.target(), old);
    cluster.crash(old);
    assert_eq!(kv.put(&mut cluster, b"k", b"2", 500), Ok(some("1")));
    assert_ne!(kv.target(), old);
    assert_eq!(kv.get(&mut cluster, b"k", 100), Ok(some("2")));
}

#[test]
fn the_same_request_twice_in_the_log_is_applied_once() {
    let mut cluster = KvCluster::new(3, 2);
    let leader = elect(&mut cluster);
    let put = req(
        1,
        1,
        ClientOp::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        },
    );
    let first = cluster.submit(leader, put.clone()).unwrap();
    let second = cluster.submit(leader, put.clone()).unwrap();
    assert_ne!(first.index, second.index, "both copies are in the log");
    assert_eq!(settle(&mut cluster, &first, 100), Poll::Done(None));
    assert_eq!(
        settle(&mut cluster, &second, 100),
        Poll::Done(None),
        "same answer"
    );
    assert_eq!(copies(&cluster, leader, put.id), 2);
    assert_eq!(cluster.store(leader).unwrap().last_seq(ClientId::new(1)), 1);
}

#[test]
fn a_retry_after_a_leader_change_is_applied_once_with_the_first_answer() {
    for seed in 0..10 {
        let mut cluster = KvCluster::new(3, seed);
        let mut other = client(2, cluster.ids());
        other.put(&mut cluster, b"k", b"x", 500).unwrap();
        let old = cluster.leader().unwrap();

        // Client 1 deletes k. The delete commits but the answer never reaches it.
        let delete = req(1, 1, ClientOp::Delete { key: b"k".to_vec() });
        let ticket = cluster.submit(old, delete.clone()).unwrap();
        assert_eq!(settle(&mut cluster, &ticket, 100), Poll::Done(some("x")));

        // Someone else writes k again, then the leader dies.
        other.put(&mut cluster, b"k", b"y", 300).unwrap();
        cluster.crash(old);

        // Client 1 times out and sends the same delete to another node.
        let retry_at = cluster.ids().into_iter().find(|&n| n != old).unwrap();
        let retry = submit(&mut cluster, retry_at, &delete);
        assert_ne!(retry.node, old);
        assert_eq!(
            settle(&mut cluster, &retry, 300),
            Poll::Done(some("x")),
            "seed {seed}: the retry gets the first answer back"
        );
        assert_eq!(copies(&cluster, retry.node, delete.id), 2, "seed {seed}");
        assert_eq!(
            other.get(&mut cluster, b"k", 300),
            Ok(some("y")),
            "seed {seed}: the retry did not delete the newer value"
        );

        // The old leader comes back and agrees.
        cluster.restart(old);
        ticks(&mut cluster, 60);
        assert_eq!(cluster.store(old).unwrap().get(b"k"), Some(&b"y"[..]));
    }
}

#[test]
fn a_client_retrying_through_redirects_never_applies_twice() {
    for seed in 0..10 {
        let mut cluster = KvCluster::new(5, seed + 100);
        let leader = elect(&mut cluster);
        ticks(&mut cluster, 10);
        // Every node gets the same put once, as a client retrying everywhere would.
        let put = req(
            7,
            1,
            ClientOp::Put {
                key: b"n".to_vec(),
                value: b"1".to_vec(),
            },
        );
        let mut tickets = Vec::new();
        for node in cluster.ids() {
            tickets.push(submit(&mut cluster, node, &put));
        }
        for ticket in &tickets {
            assert_eq!(settle(&mut cluster, ticket, 300), Poll::Done(None));
        }
        assert_eq!(copies(&cluster, leader, put.id), 5);
        let mut kv = client(8, cluster.ids());
        assert_eq!(kv.get(&mut cluster, b"n", 300), Ok(some("1")));
    }
}

#[test]
fn a_cut_off_old_leader_never_serves_a_stale_read() {
    for seed in 0..10 {
        let mut cluster = KvCluster::new(5, seed + 40);
        let mut writer = client(1, cluster.ids());
        writer.put(&mut cluster, b"k", b"old", 500).unwrap();
        ticks(&mut cluster, 20);
        let old = cluster.leader().unwrap();
        let rest: Vec<NodeId> = cluster.ids().into_iter().filter(|&n| n != old).collect();
        cluster.net_mut().set_partition(&[old], &rest, true);

        // The majority moves on and commits a newer value.
        let mut majority_client = client(2, rest.clone());
        assert_eq!(
            majority_client.put(&mut cluster, b"k", b"new", 500),
            Ok(some("old"))
        );
        assert_eq!(cluster.raft().node(old).unwrap().role(), Role::Leader);
        assert_eq!(
            cluster.store(old).unwrap().get(b"k"),
            Some(&b"old"[..]),
            "seed {seed}: the old leader's own state is stale"
        );

        // A read sent straight to the old leader is accepted but never answered.
        let read = req(3, 1, ClientOp::Get { key: b"k".to_vec() });
        let stuck = cluster.submit(old, read).unwrap();
        for _ in 0..200 {
            assert_eq!(cluster.poll(&stuck), Poll::Pending, "seed {seed}");
            cluster.tick();
        }

        // A client that starts at the old leader gives up on it and reads
        // the new value from the majority.
        let mut order = vec![old];
        order.extend(&rest);
        let mut reader = client(4, order);
        assert_eq!(
            reader.get(&mut cluster, b"k", 500),
            Ok(some("new")),
            "seed {seed}"
        );
        assert_ne!(reader.target(), old);

        // After the partition heals, every read sees the newest value.
        cluster.net_mut().set_partition(&[old], &rest, false);
        assert_eq!(settle(&mut cluster, &stuck, 300), Poll::Lost);
        ticks(&mut cluster, 30);
        assert_eq!(cluster.store(old).unwrap().get(b"k"), Some(&b"new"[..]));
        let mut late = client(5, vec![old]);
        assert_eq!(
            late.get(&mut cluster, b"k", 300),
            Ok(some("new")),
            "seed {seed}"
        );
    }
}

#[test]
fn reads_during_a_minority_partition_see_every_finished_write() {
    for seed in 0..10 {
        let mut cluster = KvCluster::new(5, seed + 70);
        let ids = cluster.ids();
        let mut kv = client(1, ids.clone());
        kv.put(&mut cluster, b"c", b"0", 500).unwrap();
        let leader = cluster.leader().unwrap();
        // Cut the leader and one follower off from the other three.
        let follower = *ids.iter().find(|&&n| n != leader).unwrap();
        let minority = [leader, follower];
        let majority: Vec<NodeId> = ids
            .iter()
            .copied()
            .filter(|n| !minority.contains(n))
            .collect();
        cluster.net_mut().set_partition(&minority, &majority, true);
        for i in 1..=5u32 {
            let value = i.to_string();
            kv.put(&mut cluster, b"c", value.as_bytes(), 1000).unwrap();
            assert_eq!(
                kv.get(&mut cluster, b"c", 1000),
                Ok(some(&value)),
                "seed {seed} write {i}"
            );
        }
        cluster.net_mut().set_partition(&minority, &majority, false);
        let mut fresh = client(2, minority.to_vec());
        assert_eq!(
            fresh.get(&mut cluster, b"c", 1000),
            Ok(some("5")),
            "seed {seed}"
        );
    }
}
