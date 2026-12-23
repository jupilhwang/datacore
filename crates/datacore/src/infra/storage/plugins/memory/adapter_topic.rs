// Memory adapter topic operations.

use super::{PartitionStore, TopicStore};
use crate::domain::{TopicConfig, TopicMetadata};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn generate_topic_id(name: &str) -> Vec<u8> {
    let nanos = now_ms();
    let mut id = Vec::with_capacity(16);
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    id.extend_from_slice(&hash.to_be_bytes());
    id.extend_from_slice(&(nanos as u64).to_be_bytes());
    id
}

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_topic_create(&mut self) {
        self.metrics.topic_create_count += 1;
    }
    pub fn inc_topic_delete(&mut self) {
        self.metrics.topic_delete_count += 1;
    }
    pub fn inc_topic_lookup(&mut self) {
        self.metrics.topic_lookup_count += 1;
    }
    pub fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        if name.is_empty() || partitions <= 0 {
            self.inc_error();
            return Err("invalid topic name or partition count".to_string());
        }
        if self.topics.contains_key(&name) {
            self.inc_error();
            return Err(format!("topic already exists: {}", name));
        }
        let topic_id = generate_topic_id(&name);
        let metadata = TopicMetadata {
            name: name.clone(),
            topic_id: topic_id.clone(),
            partition_count: partitions,
            config: HashMap::new(),
            is_internal: false,
        };
        let use_mmap = self.config.use_mmap;
        let mut parts = Vec::new();
        let mut mmap_parts = Vec::new();
        for p in 0..partitions {
            if use_mmap {
                let cfg = crate::infra::storage::plugins::memory::MmapPartitionConfig {
                    topic_name: name.clone(),
                    partition: p,
                    base_dir: self.config.mmap_dir.clone(),
                    segment_size: self.config.segment_size,
                    sync_on_write: self.config.sync_on_append,
                };
                mmap_parts.push(crate::infra::storage::plugins::memory::new_mmap_partition(
                    cfg,
                )?);
            } else {
                parts.push(Box::new(PartitionStore {
                    records: Vec::new(),
                    base_offset: 0,
                    high_watermark: 0,
                    lock: std::sync::RwLock::new(()),
                }));
            }
        }
        self.topics.insert(
            name.clone(),
            Box::new(TopicStore {
                metadata: metadata.clone(),
                config,
                partitions: parts,
                mmap_partitions: mmap_parts,
                use_mmap,
                lock: std::sync::RwLock::new(()),
            }),
        );
        let id_hex: String = topic_id.iter().map(|b| format!("{:02x}", b)).collect();
        self.topic_id_index.insert(id_hex, name);
        self.inc_topic_create();
        Ok(metadata)
    }
    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        if self.topics.remove(&name).is_none() {
            self.inc_error();
            return Err(format!("topic not found: {}", name));
        }
        self.topic_id_index.retain(|_, v| v != &name);
        self.inc_topic_delete();
        Ok(())
    }
    pub fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        let mut list: Vec<TopicMetadata> =
            self.topics.values().map(|t| t.metadata.clone()).collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(list)
    }
    pub fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        self.inc_topic_lookup();
        self.topics
            .get(&name)
            .map(|t| t.metadata.clone())
            .ok_or_else(|| format!("topic not found: {}", name))
    }
    pub fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        let hex: String = topic_id.iter().map(|b| format!("{:02x}", b)).collect();
        let name = self
            .topic_id_index
            .get(&hex)
            .cloned()
            .ok_or_else(|| "topic id not found".to_string())?;
        self.get_topic(name)
    }
    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        let Some(topic) = self.topics.get_mut(&name) else {
            self.inc_error();
            return Err(format!("topic not found: {}", name));
        };
        let current = if topic.use_mmap {
            topic.mmap_partitions.len() as isize
        } else {
            topic.partitions.len() as isize
        };
        if new_count <= current {
            return Err("new partition count must be greater".to_string());
        }
        for p in current..new_count {
            if topic.use_mmap {
                let cfg = crate::infra::storage::plugins::memory::MmapPartitionConfig {
                    topic_name: name.clone(),
                    partition: p,
                    base_dir: self.config.mmap_dir.clone(),
                    segment_size: self.config.segment_size,
                    sync_on_write: self.config.sync_on_append,
                };
                topic.mmap_partitions.push(
                    crate::infra::storage::plugins::memory::new_mmap_partition(cfg)?,
                );
            } else {
                topic.partitions.push(Box::new(PartitionStore {
                    records: Vec::new(),
                    base_offset: 0,
                    high_watermark: 0,
                    lock: std::sync::RwLock::new(()),
                }));
            }
        }
        topic.metadata.partition_count = new_count;
        Ok(())
    }
}
