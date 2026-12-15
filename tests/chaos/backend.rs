//! The storage a chaos run puts under its nodes. Memory is the fast one.
//! Disk and Bedrock keep every node's state in files, and a restart closes
//! the store and opens it again from those files.

use ballot::{
    raft::RaftCluster,
    storage::{DiskStorage, Durability, MemStorage, Reopen},
    types::NodeId,
};

use crate::common::TempDir;

pub trait Backend: Sized {
    type Store: Reopen;

    const NAME: &'static str;

    /// A backend with no nodes yet. `tag` names its directory when it has one.
    fn fresh(tag: &str) -> Self;

    /// The store for node `id`. Calling it again for the same id on a file
    /// backend opens the files the first call made.
    fn store(&mut self, id: NodeId) -> Self::Store;

    /// Nodes `1..=size`.
    fn cluster(&mut self, size: usize, seed: u64) -> RaftCluster<Self::Store> {
        let stores = (1..=size as u64)
            .map(|n| self.store(NodeId::new(n)))
            .collect();
        RaftCluster::with_stores(stores, seed).expect("open fresh stores")
    }
}

pub struct Memory;

impl Backend for Memory {
    type Store = MemStorage;
    const NAME: &'static str = "memory";

    fn fresh(_: &str) -> Self {
        Memory
    }

    fn store(&mut self, _: NodeId) -> MemStorage {
        MemStorage::default()
    }
}

/// Files in a temp directory, buffered so a test run stays fast. A crash in
/// the simulator is the process dying, which buffered writes survive.
pub struct Disk(TempDir);

impl Backend for Disk {
    type Store = DiskStorage;
    const NAME: &'static str = "disk";

    fn fresh(tag: &str) -> Self {
        Disk(TempDir::new(&format!("chaos-disk-{tag}")))
    }

    fn store(&mut self, id: NodeId) -> DiskStorage {
        DiskStorage::open_with(self.0.path().join(id.to_string()), Durability::Buffered)
            .expect("open disk store")
    }
}

#[cfg(feature = "bedrock")]
pub use bedrock::Bedrock;

#[cfg(feature = "bedrock")]
mod bedrock {
    use ballot::storage::BedrockStorage;

    use super::*;

    pub struct Bedrock(TempDir);

    impl Backend for Bedrock {
        type Store = BedrockStorage;
        const NAME: &'static str = "bedrock";

        fn fresh(tag: &str) -> Self {
            Bedrock(TempDir::new(&format!("chaos-bedrock-{tag}")))
        }

        fn store(&mut self, id: NodeId) -> BedrockStorage {
            BedrockStorage::open_with(self.0.path().join(id.to_string()), Durability::Buffered)
                .expect("open bedrock journal")
        }
    }
}

#[cfg(test)]
mod tests {
    use ballot::log::Command;

    use super::*;

    /// Writes through a leader, restarts a follower, and checks it kept its log.
    fn survives_a_restart<B: Backend>() {
        let mut backend = B::fresh("restart");
        let mut cluster = backend.cluster(3, 5);
        let (leader, _) = cluster.run_until_leader(500).unwrap();
        for n in 0..5u8 {
            cluster
                .propose(Command::Put {
                    key: vec![n],
                    value: vec![n],
                })
                .unwrap();
        }
        for _ in 0..100 {
            cluster.tick();
        }
        let follower = (1..=3).map(NodeId::new).find(|&n| n != leader).unwrap();
        let before = cluster.node(follower).unwrap().log().unwrap();
        let term = cluster.node(follower).unwrap().term();
        assert!(before.len() >= 6, "{} on {}", before.len(), B::NAME);
        cluster.crash(follower);
        cluster.restart(follower);
        let node = cluster.node(follower).unwrap();
        assert_eq!(node.log().unwrap(), before, "{}", B::NAME);
        assert_eq!(node.term(), term, "{}", B::NAME);
    }

    #[test]
    fn memory_keeps_its_state_across_a_restart() {
        survives_a_restart::<Memory>();
    }

    #[test]
    fn disk_keeps_its_state_across_a_restart() {
        survives_a_restart::<Disk>();
    }

    #[cfg(feature = "bedrock")]
    #[test]
    fn bedrock_keeps_its_state_across_a_restart() {
        survives_a_restart::<Bedrock>();
    }

    #[test]
    fn asking_a_file_backend_for_a_store_twice_opens_the_same_files() {
        let mut disk = Disk::fresh("twice");
        let id = NodeId::new(2);
        let mut raft_store = disk.store(id);
        ballot::storage::Storage::append(
            &mut raft_store,
            &[ballot::log::Entry::new(
                ballot::types::LogIndex::new(1),
                ballot::types::Term::new(1),
                Command::Noop,
            )],
        )
        .unwrap();
        drop(raft_store);
        let again = disk.store(id);
        assert_eq!(
            ballot::storage::Storage::last_index(&again).unwrap(),
            ballot::types::LogIndex::new(1)
        );
    }
}
