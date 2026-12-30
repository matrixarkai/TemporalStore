// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;

use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::RaftLogReader;
use rocksdb::{Direction, IteratorMode, WriteBatch, WriteOptions, DB};
use serde::{Deserialize, Serialize};

use super::metadata_consensus_wire as wire;
use super::{MetaCommand, Status};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TimedMetaCommand {
    pub(super) command: MetaCommand,
    pub(super) leader_time_ms: u64,
}

impl std::fmt::Display for TimedMetaCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "metadata command at {}", self.leader_time_ms)
    }
}

openraft::declare_raft_types!(
    pub(super) MetaConsensusTypes:
        D = TimedMetaCommand,
        R = Status,
);

const VOTE: &[u8] = b"v";
const COMMITTED: &[u8] = b"c";
const PURGED: &[u8] = b"p";
const LOG_END: [u8; 9] = [b'l' + 1, 0, 0, 0, 0, 0, 0, 0, 0];

type LogEntry = EntryOf<MetaConsensusTypes>;
type StoreError = io::Error;
pub(super) type LogId = LogIdOf<MetaConsensusTypes>;
pub(super) type Vote = VoteOf<MetaConsensusTypes>;

#[derive(Clone)]
pub(super) struct MetaConsensusLog(pub(super) Arc<DB>);

impl MetaConsensusLog {
    pub(super) fn open(path: &Path) -> Result<Self, StoreError> {
        std::fs::create_dir_all(path)?;
        DB::open_default(path)
            .map(|db| Self(Arc::new(db)))
            .map_err(io::Error::other)
    }

    fn get<T>(
        &self,
        key: &[u8],
        decode: fn(&[u8]) -> io::Result<T>,
    ) -> Result<Option<T>, io::Error> {
        self.0
            .get(key)
            .map_err(io::Error::other)?
            .map(|bytes| decode(&bytes))
            .transpose()
    }

    pub(super) async fn write(&self, batch: WriteBatch) -> Result<(), io::Error> {
        let db = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mut options = WriteOptions::default();
            options.set_sync(true);
            db.write_opt(batch, &options)
        })
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
    }
}

fn log_key(index: u64) -> [u8; 9] {
    let mut key = [b'l'; 9];
    key[1..].copy_from_slice(&index.to_be_bytes());
    key
}

impl RaftLogReader<MetaConsensusTypes> for MetaConsensusLog {
    async fn read_vote(&mut self) -> Result<Option<Vote>, StoreError> {
        self.get(VOTE, wire::decode_vote)
    }

    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: R,
    ) -> Result<Vec<LogEntry>, StoreError> {
        let start = match range.start_bound() {
            Bound::Included(index) => *index,
            Bound::Excluded(index) => match index.checked_add(1) {
                Some(index) => index,
                None => return Ok(Vec::new()),
            },
            Bound::Unbounded => 0,
        };
        let mut entries = Vec::new();
        for record in self
            .0
            .iterator(IteratorMode::From(&log_key(start), Direction::Forward))
        {
            let (key, value) = record.map_err(io::Error::other)?;
            if key.first() != Some(&b'l') {
                break;
            }
            let entry: LogEntry = wire::decode_entry(&value)?;
            if !range.contains(&entry.log_id.index) {
                break;
            }
            entries.push(entry);
        }
        Ok(entries)
    }
}

impl RaftLogStorage<MetaConsensusTypes> for MetaConsensusLog {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<MetaConsensusTypes>, StoreError> {
        let last_purged_log_id = self.get(PURGED, wire::decode_log_id)?;
        let mut last_log_id = last_purged_log_id;
        if let Some(record) = self
            .0
            .iterator(IteratorMode::From(&log_key(u64::MAX), Direction::Reverse))
            .next()
        {
            let (key, bytes) = record.map_err(io::Error::other)?;
            if key.first() == Some(&b'l') {
                let entry: LogEntry = wire::decode_entry(&bytes)?;
                last_log_id = Some(entry.log_id);
            }
        }
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), StoreError> {
        let mut batch = WriteBatch::default();
        batch.put(VOTE, wire::encode_vote(vote));
        self.write(batch).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), StoreError> {
        let mut batch = WriteBatch::default();
        if let Some(log_id) = committed {
            put_log_id(&mut batch, COMMITTED, log_id)?;
        } else {
            batch.delete(COMMITTED);
        }
        self.write(batch).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, StoreError> {
        self.get(COMMITTED, wire::decode_log_id)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<MetaConsensusTypes>,
    ) -> Result<(), StoreError>
    where
        I: IntoIterator<Item = LogEntry> + Send,
        I::IntoIter: Send,
    {
        let mut batch = WriteBatch::default();
        for entry in entries {
            batch.put(log_key(entry.log_id.index), wire::encode_entry(&entry));
        }
        let result = self.write(batch).await;
        callback.io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|error| std::io::Error::other(error.to_string())),
        );
        result
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), StoreError> {
        let start = match last_log_id {
            Some(log) => match log.index.checked_add(1) {
                Some(index) => index,
                None => return Ok(()),
            },
            None => 0,
        };
        let mut batch = WriteBatch::default();
        batch.delete_range(log_key(start), LOG_END);
        self.write(batch).await
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), StoreError> {
        let mut batch = WriteBatch::default();
        let end = log_id.index.checked_add(1).map(log_key).unwrap_or(LOG_END);
        batch.delete_range(log_key(0), end);
        put_log_id(&mut batch, PURGED, log_id)?;
        self.write(batch).await
    }
}

fn put_log_id(batch: &mut WriteBatch, key: &[u8], log_id: LogId) -> Result<(), StoreError> {
    batch.put(key, wire::encode_log_id(&log_id));
    Ok(())
}
