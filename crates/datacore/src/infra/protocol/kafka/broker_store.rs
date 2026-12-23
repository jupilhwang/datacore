// Broker-level storage abstraction with built-in memory and StoragePort bridges.

use crate::domain::{ControlRecordType, PartitionOffset, Record, TopicConfig, TopicPartition};
use crate::infra::protocol::kafka::codec::{encode_record_batch, parse_record_batch};
use crate::infra::storage::plugins::memory::{AppendOutcome, FetchOutcome, MemoryStore, TopicInfo};
use crate::service::port::{OffsetStoragePort, RecordStoragePort, StoragePort, TopicStoragePort};
use std::sync::{Arc, Mutex};

pub trait BrokerStore: Send + Sync {
    fn create_topic(
        &self,
        name: &str,
        partitions: isize,
        is_internal: bool,
    ) -> Result<TopicInfo, String>;
    fn ensure_topic(&self, name: &str, min_partitions: isize) -> Result<TopicInfo, String>;
    fn delete_topic(&self, name: &str) -> Result<(), String>;
    fn list_topics(&self) -> Vec<TopicInfo>;
    fn get_topic(&self, name: &str) -> Option<TopicInfo>;
    fn get_topic_by_id(&self, topic_id: &[u8]) -> Option<TopicInfo>;
    fn add_partitions(&self, name: &str, new_count: isize) -> Result<TopicInfo, String>;
    fn append(&self, topic: &str, partition: i32, records: &[u8]) -> Result<AppendOutcome, String>;
    fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<FetchOutcome, String>;
    fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<(i64, i64), String>;
    fn commit_offset(&self, group_id: &str, topic: &str, partition: i32, offset: i64);
    fn fetch_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<i64>;
    fn list_group_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)>;
}

impl BrokerStore for MemoryStore {
    fn create_topic(
        &self,
        name: &str,
        partitions: isize,
        is_internal: bool,
    ) -> Result<TopicInfo, String> {
        MemoryStore::create_topic(self, name, partitions, is_internal)
    }
    fn ensure_topic(&self, name: &str, min_partitions: isize) -> Result<TopicInfo, String> {
        MemoryStore::ensure_topic(self, name, min_partitions)
    }
    fn delete_topic(&self, name: &str) -> Result<(), String> {
        MemoryStore::delete_topic(self, name)
    }
    fn list_topics(&self) -> Vec<TopicInfo> {
        MemoryStore::list_topics(self)
    }
    fn get_topic(&self, name: &str) -> Option<TopicInfo> {
        MemoryStore::get_topic(self, name)
    }
    fn get_topic_by_id(&self, topic_id: &[u8]) -> Option<TopicInfo> {
        MemoryStore::get_topic_by_id(self, topic_id)
    }
    fn add_partitions(&self, name: &str, new_count: isize) -> Result<TopicInfo, String> {
        MemoryStore::add_partitions(self, name, new_count)
    }
    fn append(&self, topic: &str, partition: i32, records: &[u8]) -> Result<AppendOutcome, String> {
        MemoryStore::append(self, topic, partition, records)
    }
    fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<FetchOutcome, String> {
        MemoryStore::fetch(self, topic, partition, offset, max_bytes)
    }
    fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<(i64, i64), String> {
        MemoryStore::list_offset(self, topic, partition, timestamp)
    }
    fn commit_offset(&self, group_id: &str, topic: &str, partition: i32, offset: i64) {
        MemoryStore::commit_offset(self, group_id, topic, partition, offset);
    }
    fn fetch_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<i64> {
        MemoryStore::fetch_offset(self, group_id, topic, partition)
    }
    fn list_group_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)> {
        MemoryStore::list_group_offsets(self, group_id)
    }
}

/// Adapts any `StoragePort` (built-in adapter or dynamic plugin) to the broker's raw-batch store API.
pub struct StoragePortBridge {
    port: Mutex<Box<dyn StoragePort>>,
}

impl StoragePortBridge {
    pub fn new(port: Box<dyn StoragePort>) -> Self {
        Self {
            port: Mutex::new(port),
        }
    }
    fn with_port<T>(&self, f: impl FnOnce(&mut dyn StoragePort) -> T) -> T {
        let mut guard = match self.port.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        f(guard.as_mut())
    }
    fn default_config() -> TopicConfig {
        TopicConfig {
            retention_ms: 604800000,
            retention_bytes: -1,
            segment_bytes: 1073741824,
            cleanup_policy: "delete".to_string(),
            min_insync_replicas: 1,
            max_message_bytes: 1048576,
            compression_type: "none".to_string(),
        }
    }
    fn metadata_to_info(meta: crate::domain::TopicMetadata) -> TopicInfo {
        let mut id = [0u8; 16];
        let n = meta.topic_id.len().min(16);
        id[..n].copy_from_slice(&meta.topic_id[..n]);
        TopicInfo {
            name: meta.name,
            topic_id: id,
            partition_count: meta.partition_count,
            is_internal: meta.is_internal,
        }
    }
    fn metadata_to_info_owned(meta: crate::domain::TopicMetadata) -> TopicInfo {
        Self::metadata_to_info(meta)
    }
}

impl BrokerStore for StoragePortBridge {
    fn create_topic(
        &self,
        name: &str,
        partitions: isize,
        is_internal: bool,
    ) -> Result<TopicInfo, String> {
        let mut cfg = Self::default_config();
        if is_internal {
            cfg.cleanup_policy = "compact".to_string();
        }
        self.with_port(|p| {
            p.create_topic(name.to_string(), partitions, cfg)
                .map(Self::metadata_to_info_owned)
        })
    }
    fn ensure_topic(&self, name: &str, min_partitions: isize) -> Result<TopicInfo, String> {
        let need = min_partitions.max(1);
        self.with_port(|p| {
            if let Ok(meta) = p.get_topic(name.to_string()) {
                if meta.partition_count >= need {
                    return Ok(Self::metadata_to_info(meta));
                }
                p.add_partitions(name.to_string(), need)?;
                let meta = p.get_topic(name.to_string())?;
                return Ok(Self::metadata_to_info(meta));
            }
            p.create_topic(name.to_string(), need, Self::default_config())
                .map(Self::metadata_to_info_owned)
        })
    }
    fn delete_topic(&self, name: &str) -> Result<(), String> {
        self.with_port(|p| p.delete_topic(name.to_string()))
    }
    fn list_topics(&self) -> Vec<TopicInfo> {
        self.with_port(|p| {
            p.list_topics()
                .unwrap_or_default()
                .into_iter()
                .map(Self::metadata_to_info_owned)
                .collect()
        })
    }
    fn get_topic(&self, name: &str) -> Option<TopicInfo> {
        self.with_port(|p| {
            p.get_topic(name.to_string())
                .ok()
                .map(Self::metadata_to_info_owned)
        })
    }
    fn get_topic_by_id(&self, topic_id: &[u8]) -> Option<TopicInfo> {
        self.with_port(|p| {
            p.get_topic_by_id(topic_id.to_vec())
                .ok()
                .map(Self::metadata_to_info_owned)
        })
    }
    fn add_partitions(&self, name: &str, new_count: isize) -> Result<TopicInfo, String> {
        self.with_port(|p| {
            p.add_partitions(name.to_string(), new_count)?;
            let meta = p.get_topic(name.to_string())?;
            Ok(Self::metadata_to_info(meta))
        })
    }
    fn append(&self, topic: &str, partition: i32, records: &[u8]) -> Result<AppendOutcome, String> {
        if partition < 0 {
            return Err("invalid partition".to_string());
        }
        self.ensure_topic(topic, partition as isize + 1)?;
        let parsed = parse_record_batches(records)?;
        if parsed.is_empty() {
            return Err("empty record batch".to_string());
        }
        self.with_port(|p| {
            let res = p.append(topic.to_string(), partition as isize, parsed, -1)?;
            Ok(AppendOutcome {
                base_offset: res.base_offset,
                log_append_time: res.log_append_time,
                log_start_offset: res.log_start_offset,
                record_count: res.record_count,
            })
        })
    }
    fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<FetchOutcome, String> {
        if partition < 0 {
            return Err("invalid partition".to_string());
        }
        self.with_port(|p| {
            let res = p.fetch(
                topic.to_string(),
                partition as isize,
                offset.max(0),
                if max_bytes <= 0 {
                    i32::MAX as isize
                } else {
                    max_bytes as isize
                },
            )?;
            let bytes = if res.records.is_empty() {
                Vec::new()
            } else {
                encode_record_batch(res.records, res.first_offset)
            };
            Ok(FetchOutcome {
                records: bytes,
                high_watermark: res.high_watermark,
                last_stable_offset: res.last_stable_offset,
                log_start_offset: res.log_start_offset,
            })
        })
    }
    fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<(i64, i64), String> {
        self.with_port(|p| {
            let info = p.get_partition_info(topic.to_string(), partition as isize)?;
            if timestamp == -2 {
                return Ok((-1, info.earliest_offset));
            }
            if timestamp == -1 {
                return Ok((-1, info.high_watermark));
            }
            if info.high_watermark <= info.earliest_offset {
                return Ok((-1, info.high_watermark));
            }
            let fetched = p.fetch(
                topic.to_string(),
                partition as isize,
                info.earliest_offset,
                i32::MAX as isize,
            )?;
            for (i, rec) in fetched.records.iter().enumerate() {
                if rec.timestamp >= timestamp {
                    return Ok((rec.timestamp, fetched.first_offset + i as i64));
                }
            }
            Ok((-1, info.high_watermark))
        })
    }
    fn commit_offset(&self, group_id: &str, topic: &str, partition: i32, offset: i64) {
        let _ = self.with_port(|p| {
            p.commit_offsets(
                group_id.to_string(),
                vec![PartitionOffset {
                    topic: topic.to_string(),
                    partition: partition as isize,
                    offset,
                    leader_epoch: -1,
                    metadata: String::new(),
                }],
            )
        });
    }
    fn fetch_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<i64> {
        self.with_port(|p| {
            p.fetch_offsets(
                group_id.to_string(),
                vec![TopicPartition {
                    topic: topic.to_string(),
                    partition: partition as isize,
                }],
            )
            .ok()
            .and_then(|mut v| v.pop())
            .map(|r| r.offset)
            .filter(|o| *o >= 0)
        })
    }
    fn list_group_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)> {
        self.with_port(|p| p.list_group_offsets(group_id.to_string()))
    }
}

fn parse_record_batches(data: &[u8]) -> Result<Vec<Record>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        if data.len() - pos < 61 {
            return Err("record batch too short".to_string());
        }
        let batch_len = i32::from_be_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        if batch_len < 49 {
            return Err("invalid record batch length".to_string());
        }
        let total = 12usize
            .checked_add(batch_len as usize)
            .ok_or_else(|| "record batch length overflow".to_string())?;
        if pos + total > data.len() {
            return Err("truncated record batch".to_string());
        }
        let batch = parse_record_batch(data[pos..pos + total].to_vec())?;
        out.extend(batch.records);
        pos += total;
    }
    Ok(out)
}

pub type SharedBrokerStore = Arc<dyn BrokerStore>;

#[allow(dead_code)]
fn _use_control(_: ControlRecordType) {}
