// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::io::{self, Write};
use std::path::Path;
use temporalstore_rust::raft::RaftReplicaRole;

use temporalstore_rust::raft::InitialShardAssignment as Assignment;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct LocalAssignment {
    #[serde(flatten)]
    assignment: Assignment,
    #[serde(default)]
    learner: bool,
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

    fn assignments(&self) -> io::Result<BTreeMap<ShardId, LocalAssignment>> {
        match std::fs::read(self.directory.join("assignments.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(io::Error::other),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error),
        }
    }

    fn persist(&self, assignments: &BTreeMap<ShardId, LocalAssignment>) -> io::Result<()> {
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
        assignment
            .normalize()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let valid = assignment
            .nodes
            .iter()
            .any(|node| node.node_id == self.local_node_id && node.addr == self.advertised_addr);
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
        local: LocalAssignment,
    ) -> Result<ServerRaftState, temporalstore_rust::RaftError> {
        let assignment = local.assignment;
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
            Some((assignment.nodes, local.learner)),
        )
    }

    pub(super) fn restore(
        &self,
        groups: &mut BTreeMap<ShardId, ServerRaftState>,
    ) -> io::Result<()> {
        for (id, mut local) in self.assignments()? {
            self.validate(&mut local.assignment)?;
            if local.assignment.shard_id != id || groups.contains_key(&id) {
                return Err(io::Error::other(
                    "online Raft assignment conflicts with startup membership",
                ));
            }
            groups.insert(id, self.open(local).map_err(io::Error::other)?);
        }
        Ok(())
    }

    fn serving_path(&self, shard_id: ShardId) -> PathBuf {
        self.directory
            .join(shard_id.to_string())
            .join("serving.json")
    }

    fn is_serving_voter(&self, groups: &ServerRaftGroups, shard_id: ShardId) -> bool {
        let Ok(group) = groups.for_shard(shard_id) else {
            return false;
        };
        if group
            .runtime
            .cluster()
            .joint_membership()
            .is_some_and(|joint| !joint.new_voters.contains(&self.local_node_id))
        {
            return false;
        }
        group.runtime.status().nodes.iter().any(|node| {
            node.node_id == self.local_node_id && node.replica_role == RaftReplicaRole::Voter
        })
    }

    pub(super) fn load_initial(
        &self,
        request: LoadShardRequest,
        groups: &ServerRaftGroups,
        engine: &TemporalEngine,
        replacement: bool,
        load: impl FnOnce(LoadShardRequest) -> LoadShardResponse,
    ) -> LoadShardResponse {
        let _installation = self
            .installation
            .lock()
            .expect("Raft bootstrap lock poisoned");
        if request.load_version == 0
            || request.local_node_id != Some(self.local_node_id)
            || !self
                .assignments()
                .is_ok_and(|assignments| assignments.contains_key(&request.shard_id))
        {
            return LoadShardResponse {
                status: Status::error(
                    "bootstrap_conflict",
                    "shard assignment is missing or has a different local node",
                ),
            };
        }
        if !replacement && !self.is_serving_voter(groups, request.shard_id) {
            return LoadShardResponse {
                status: Status::error("bootstrap_conflict", "local node is not an active voter"),
            };
        }
        let path = self.serving_path(request.shard_id);
        let saved = match self.read_serving_request(&path) {
            Ok(saved) => saved,
            Err(error) => {
                return LoadShardResponse {
                    status: Status::error("bootstrap_io", error.to_string()),
                }
            }
        };
        if saved.is_some_and(|saved| saved != request) {
            return LoadShardResponse {
                status: Status::error(
                    "bootstrap_conflict",
                    "another serving request is already durable",
                ),
            };
        }
        let response = load(request.clone());
        if !response.status.ok && response.status.code != "already_exists" {
            return response;
        }
        if response.status.code == "already_exists"
            && !engine.get_info(request.shard_id).info.is_some_and(|info| {
                info.loaded
                    && info.load_version == request.load_version
                    && info.local_node_id == request.local_node_id
                    && info.table_name == request.table_name
                    && info.start_routing_bucket == request.start_routing_bucket
                    && info.end_routing_bucket == request.end_routing_bucket
                    && info.shard_uri == request.shard_uri
                    && info.readonly == request.readonly
            })
        {
            return LoadShardResponse {
                status: Status::error("bootstrap_conflict", "another shard generation is loaded"),
            };
        }
        match self.write_serving_request(&path, &request) {
            Ok(()) => response,
            Err(error) => LoadShardResponse {
                status: Status::error("bootstrap_io", error.to_string()),
            },
        }
    }

    fn read_serving_request(&self, path: &Path) -> io::Result<Option<LoadShardRequest>> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(io::Error::other),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn write_serving_request(&self, path: &Path, request: &LoadShardRequest) -> io::Result<()> {
        let parent = path.parent().expect("online shard WAL directory");
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer(&mut file, request).map_err(io::Error::other)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(path).map_err(|error| error.error)?;
        #[cfg(unix)]
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    }

    pub(super) fn restore_serving(
        &self,
        groups: &ServerRaftGroups,
        load: impl Fn(LoadShardRequest) -> LoadShardResponse,
    ) -> io::Result<()> {
        for shard_id in self.assignments()?.into_keys() {
            let path = self.serving_path(shard_id);
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let request: LoadShardRequest =
                serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            if request.shard_id != shard_id || request.local_node_id != Some(self.local_node_id) {
                return Err(io::Error::other(
                    "online shard serving record does not match its assignment",
                ));
            }
            if !self.is_serving_voter(groups, shard_id) {
                continue;
            }
            let response = load(request);
            if !response.status.ok && response.status.code != "already_exists" {
                return Err(io::Error::other(format!(
                    "could not restore shard {shard_id}: {}",
                    response.status.code
                )));
            }
        }
        Ok(())
    }

    pub(super) fn unload_and_forget(
        &self,
        shard_id: ShardId,
        load_version: Option<u64>,
        unload: impl FnOnce() -> UnloadShardResponse,
    ) -> UnloadShardResponse {
        let _installation = self
            .installation
            .lock()
            .expect("Raft bootstrap lock poisoned");
        let mut response = unload();
        if response.status.ok {
            if let Err(error) = self.forget_serving(shard_id, load_version) {
                response.status = Status::error("bootstrap_io", error.to_string());
            }
        }
        response
    }

    fn forget_serving(&self, shard_id: ShardId, load_version: Option<u64>) -> io::Result<()> {
        let path = self.serving_path(shard_id);
        let Some(request) = self.read_serving_request(&path)? else {
            return Ok(());
        };
        if load_version.is_some_and(|version| version != request.load_version) {
            return Ok(());
        }
        std::fs::remove_file(&path)?;
        #[cfg(unix)]
        std::fs::File::open(path.parent().expect("online shard WAL directory"))?.sync_all()?;
        Ok(())
    }

    pub(super) fn install(
        &self,
        groups: &arc_swap::ArcSwap<BTreeMap<ShardId, Arc<ServerRaftState>>>,
        mut assignment: Assignment,
        learner: bool,
    ) -> Status {
        if let Err(error) = self.validate(&mut assignment) {
            return Status::error("bad_request", error.to_string());
        }
        if learner && assignment.nodes.len() < 2 {
            return Status::error("bad_request", "learner bootstrap requires an existing voter");
        }
        let _installation = self
            .installation
            .lock()
            .expect("Raft bootstrap lock poisoned");
        let shard_id = assignment.shard_id;
        let local = LocalAssignment { assignment, learner };
        let mut assignments = match self.assignments() {
            Ok(assignments) => assignments,
            Err(error) => return Status::error("bootstrap_io", error.to_string()),
        };
        let installed = groups.load();
        if let Some(existing) = assignments.get(&shard_id) {
            if existing != &local {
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
            assignments.insert(shard_id, local.clone());
        }
        if let Err(error) = self.persist(&assignments) {
            return Status::error("bootstrap_io", error.to_string());
        }
        match self.open(local) {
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
