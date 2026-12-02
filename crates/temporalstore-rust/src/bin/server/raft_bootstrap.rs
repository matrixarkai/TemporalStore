// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::io::{self, Write};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Assignment {
    shard_id: ShardId,
    nodes: Vec<ProductionRaftNode>,
}

#[derive(Debug)]
pub(super) struct RaftBootstrap {
    directory: PathBuf,
    local_node_id: RaftNodeId,
    advertised_addr: String,
    cache_memory_bytes: usize,
    disk_cache_tier: bool,
    block_store_options: BlockStoreOptions,
    block_cache: Option<Arc<temporalstore_rust::block_store::block_cache::BlockCache>>,
    installation: Mutex<()>,
}

impl RaftBootstrap {
    pub(super) fn new(
        wal_dir: PathBuf,
        local_node_id: RaftNodeId,
        advertised_addr: String,
        cache_memory_bytes: usize,
        disk_cache_tier: bool,
        block_store_options: BlockStoreOptions,
        block_cache: Option<Arc<temporalstore_rust::block_store::block_cache::BlockCache>>,
    ) -> Self {
        Self {
            directory: wal_dir.join("online-shards"),
            local_node_id,
            advertised_addr,
            cache_memory_bytes,
            disk_cache_tier,
            block_store_options,
            block_cache,
            installation: Mutex::new(()),
        }
    }

    fn assignments(&self) -> io::Result<BTreeMap<ShardId, Assignment>> {
        match std::fs::read(self.directory.join("assignments.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(io::Error::other),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error),
        }
    }

    fn persist(&self, assignments: &BTreeMap<ShardId, Assignment>) -> io::Result<()> {
        std::fs::create_dir_all(&self.directory)?;
        let mut file = tempfile::NamedTempFile::new_in(&self.directory)?;
        serde_json::to_writer(&mut file, assignments).map_err(io::Error::other)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(self.directory.join("assignments.json"))
            .map_err(|error| error.error)?;
        #[cfg(unix)]
        {
            std::fs::File::open(&self.directory)?.sync_all()?;
            std::fs::File::open(self.directory.parent().expect("Raft WAL directory"))?
                .sync_all()?;
        }
        Ok(())
    }

    fn validate(&self, assignment: &mut Assignment) -> io::Result<()> {
        assignment.nodes.sort_unstable_by_key(|node| node.node_id);
        let mut ids = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        let valid = assignment.shard_id != 0
            && assignment.nodes.iter().all(|node| {
                node.node_id != 0
                    && ids.insert(node.node_id)
                    && addresses.insert(&node.addr)
                    && node.addr.rsplit_once(':').is_some_and(|(host, port)| {
                        !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port != 0)
                    })
            })
            && assignment.nodes.iter().any(|node| {
                node.node_id == self.local_node_id && node.addr == self.advertised_addr
            });
        if valid {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid shard voter assignment",
            ))
        }
    }

    fn open(
        &self,
        assignment: Assignment,
    ) -> Result<ServerRaftState, temporalstore_rust::RaftError> {
        let wal_dir = self.directory.join(assignment.shard_id.to_string());
        start_server_raft_group(
            assignment.shard_id,
            self.local_node_id,
            &self.advertised_addr,
            wal_dir.to_string_lossy().into_owned(),
            self.cache_memory_bytes,
            self.disk_cache_tier,
            self.block_store_options,
            self.block_cache.clone(),
            true,
            Some(assignment.nodes),
        )
    }

    pub(super) fn restore(
        &self,
        groups: &mut BTreeMap<ShardId, ServerRaftState>,
    ) -> io::Result<()> {
        for (id, mut assignment) in self.assignments()? {
            self.validate(&mut assignment)?;
            if assignment.shard_id != id || groups.contains_key(&id) {
                return Err(io::Error::other(
                    "online Raft assignment conflicts with startup membership",
                ));
            }
            groups.insert(id, self.open(assignment).map_err(io::Error::other)?);
        }
        Ok(())
    }

    pub(super) fn install(
        &self,
        groups: &arc_swap::ArcSwap<BTreeMap<ShardId, Arc<ServerRaftState>>>,
        mut assignment: Assignment,
    ) -> Status {
        if let Err(error) = self.validate(&mut assignment) {
            return Status::error("bad_request", error.to_string());
        }
        let _installation = self
            .installation
            .lock()
            .expect("Raft bootstrap lock poisoned");
        let shard_id = assignment.shard_id;
        let mut assignments = match self.assignments() {
            Ok(assignments) => assignments,
            Err(error) => return Status::error("bootstrap_io", error.to_string()),
        };
        let installed = groups.load();
        if let Some(existing) = assignments.get(&shard_id) {
            if existing != &assignment {
                return Status::error(
                    "bootstrap_conflict",
                    "a different voter assignment is already durable",
                );
            }
            if installed.contains_key(&shard_id) {
                return Status::ok();
            }
        } else {
            if installed.contains_key(&shard_id) {
                return Status::error("bootstrap_conflict", "shard is configured at startup");
            }
            // Persist the membership before creating WAL files so a retry or a
            // process restart cannot initialize this shard with a different quorum.
            assignments.insert(shard_id, assignment.clone());
        }
        if let Err(error) = self.persist(&assignments) {
            return Status::error("bootstrap_io", error.to_string());
        }
        match self.open(assignment) {
            Ok(group) => {
                let mut next = (**installed).clone();
                next.insert(shard_id, Arc::new(group));
                groups.store(Arc::new(next));
                Status::ok()
            }
            Err(error) => Status::error("bootstrap_raft", error.to_string()),
        }
    }
}
