use std::collections::BTreeMap;

use ballot::{
    kv::{KvClient, KvCluster, KvError, KvRequest},
    log::{ClientId, ClientOp, RequestId},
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
