// In-memory storage adapter core.

use std::collections::HashMap;

impl MemoryMetrics {
    pub fn reset(&mut self) {
        *self = MemoryMetrics {
            topic_create_count: 0,
            topic_delete_count: 0,
            topic_lookup_count: 0,
            append_count: 0,
            append_record_count: 0,
            append_bytes: 0,
            fetch_count: 0,
            fetch_record_count: 0,
            delete_records_count: 0,
            offset_commit_count: 0,
            offset_fetch_count: 0,
            group_save_count: 0,
            group_load_count: 0,
            group_delete_count: 0,
            error_count: 0,
        };
    }
    pub fn get_snapshot(&self) -> MemoryMetrics {
        MemoryMetrics {
            topic_create_count: self.topic_create_count,
            topic_delete_count: self.topic_delete_count,
            topic_lookup_count: self.topic_lookup_count,
            append_count: self.append_count,
            append_record_count: self.append_record_count,
            append_bytes: self.append_bytes,
            fetch_count: self.fetch_count,
            fetch_record_count: self.fetch_record_count,
            delete_records_count: self.delete_records_count,
            offset_commit_count: self.offset_commit_count,
            offset_fetch_count: self.offset_fetch_count,
            group_save_count: self.group_save_count,
            group_load_count: self.group_load_count,
            group_delete_count: self.group_delete_count,
            error_count: self.error_count,
        }
    }
    pub fn get_summary(&self) -> String {
        format!(
            "[Memory Metrics] topics_create={}, topics_delete={}, appends={}, records={}, fetches={}, offset_commits={}, offset_fetches={}, errors={}",
            self.topic_create_count,
            self.topic_delete_count,
            self.append_count,
            self.append_record_count,
            self.fetch_count,
            self.offset_commit_count,
            self.offset_fetch_count,
            self.error_count
        )
    }
}

impl MemoryStorageAdapter {
    pub fn inc_error(&mut self) {
        self.metrics.error_count += 1;
    }
    pub fn lookup_topic_read(&mut self, topic_name: String) -> Result<Box<TopicStore>, String> {
        self.metrics.topic_lookup_count += 1;
        let topic = self
            .topics
            .get(&topic_name)
            .ok_or_else(|| format!("topic not found: {}", topic_name))?;
        let partitions = topic
            .partitions
            .iter()
            .map(|p| {
                Box::new(PartitionStore {
                    records: p.records.clone(),
                    base_offset: p.base_offset,
                    high_watermark: p.high_watermark,
                    lock: std::sync::RwLock::new(()),
                })
            })
            .collect();
        Ok(Box::new(TopicStore {
            metadata: topic.metadata.clone(),
            config: crate::domain::TopicConfig {
                retention_ms: topic.config.retention_ms,
                retention_bytes: topic.config.retention_bytes,
                segment_bytes: topic.config.segment_bytes,
                cleanup_policy: topic.config.cleanup_policy.clone(),
                min_insync_replicas: topic.config.min_insync_replicas,
                max_message_bytes: topic.config.max_message_bytes,
                compression_type: topic.config.compression_type.clone(),
            },
            partitions,
            mmap_partitions: Vec::new(),
            use_mmap: topic.use_mmap,
            lock: std::sync::RwLock::new(()),
        }))
    }
    pub fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        Ok(crate::service::port::HealthStatus::healthy)
    }
    pub fn get_storage_capability(&self) -> crate::domain::StorageCapability {
        crate::domain::StorageCapability {
            name: "memory".to_string(),
            supports_multi_broker: false,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: false,
            is_distributed: false,
        }
    }
    pub fn get_cluster_metadata_port(
        &self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        None
    }
    pub fn get_stats(&mut self) -> StorageStats {
        let mut total_partitions = 0isize;
        let mut total_records = 0i64;
        let mut total_bytes = 0i64;
        for topic in self.topics.values() {
            total_partitions += topic.partitions.len() as isize;
            for p in &topic.partitions {
                total_records += p.records.len() as i64;
                total_bytes += p
                    .records
                    .iter()
                    .map(|r| (r.key.len() + r.value.len()) as i64)
                    .sum::<i64>();
            }
        }
        StorageStats {
            topic_count: self.topics.len() as isize,
            total_partitions,
            total_records,
            total_bytes,
            group_count: self.groups.len() as isize,
        }
    }
    pub fn get_metrics(&mut self) -> MemoryMetrics {
        self.metrics.get_snapshot()
    }
    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics.get_summary()
    }
    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }
    pub fn clear(&mut self) {
        self.topics.clear();
        self.topic_id_index.clear();
        self.groups.clear();
        self.offsets.clear();
        self.share_partition_states.clear();
        self.share_partition_by_group.clear();
    }
}

pub struct MemoryMetrics {
    pub topic_create_count: i64,
    pub topic_delete_count: i64,
    pub topic_lookup_count: i64,
    pub append_count: i64,
    pub append_record_count: i64,
    pub append_bytes: i64,
    pub fetch_count: i64,
    pub fetch_record_count: i64,
    pub delete_records_count: i64,
    pub offset_commit_count: i64,
    pub offset_fetch_count: i64,
    pub group_save_count: i64,
    pub group_load_count: i64,
    pub group_delete_count: i64,
    pub error_count: i64,
}

pub struct MemoryStorageAdapter {
    pub config: MemoryConfig,
    pub topics: HashMap<String, Box<TopicStore>>,
    pub topic_id_index: HashMap<String, String>,
    pub topics_lock: std::sync::RwLock<()>,
    pub groups: HashMap<String, crate::domain::ConsumerGroup>,
    pub offsets: HashMap<String, HashMap<String, i64>>,
    pub groups_lock: std::sync::RwLock<()>,
    pub share_partition_states: HashMap<String, crate::domain::SharePartitionState>,
    pub share_partition_by_group: HashMap<String, Vec<String>>,
    pub share_lock: std::sync::RwLock<()>,
    pub metrics: MemoryMetrics,
}

pub struct MemoryConfig {
    pub max_messages_per_partition: isize,
    pub max_bytes_per_partition: i64,
    pub retention_ms: i64,
    pub use_mmap: bool,
    pub mmap_dir: String,
    pub segment_size: i64,
    pub sync_on_append: bool,
}

pub const memory_capability: &'static str = "";

pub struct TopicStore {
    pub metadata: crate::domain::TopicMetadata,
    pub config: crate::domain::TopicConfig,
    pub partitions: Vec<Box<PartitionStore>>,
    pub mmap_partitions: Vec<Box<crate::infra::storage::plugins::memory::MmapPartitionStore>>,
    pub use_mmap: bool,
    pub lock: std::sync::RwLock<()>,
}

pub struct PartitionStore {
    pub records: Vec<crate::domain::Record>,
    pub base_offset: i64,
    pub high_watermark: i64,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_memory_adapter() -> Box<MemoryStorageAdapter> {
    new_memory_adapter_with_config(MemoryConfig {
        max_messages_per_partition: 1_000_000,
        max_bytes_per_partition: 1024 * 1024 * 1024,
        retention_ms: 604800000,
        use_mmap: false,
        mmap_dir: "./data".to_string(),
        segment_size: 1024 * 1024,
        sync_on_append: false,
    })
}

pub fn new_memory_adapter_with_config(config: MemoryConfig) -> Box<MemoryStorageAdapter> {
    Box::new(MemoryStorageAdapter {
        config,
        topics: HashMap::new(),
        topic_id_index: HashMap::new(),
        topics_lock: std::sync::RwLock::new(()),
        groups: HashMap::new(),
        offsets: HashMap::new(),
        groups_lock: std::sync::RwLock::new(()),
        share_partition_states: HashMap::new(),
        share_partition_by_group: HashMap::new(),
        share_lock: std::sync::RwLock::new(()),
        metrics: MemoryMetrics {
            topic_create_count: 0,
            topic_delete_count: 0,
            topic_lookup_count: 0,
            append_count: 0,
            append_record_count: 0,
            append_bytes: 0,
            fetch_count: 0,
            fetch_record_count: 0,
            delete_records_count: 0,
            offset_commit_count: 0,
            offset_fetch_count: 0,
            group_save_count: 0,
            group_load_count: 0,
            group_delete_count: 0,
            error_count: 0,
        },
    })
}

pub struct StorageStats {
    pub topic_count: isize,
    pub total_partitions: isize,
    pub total_records: i64,
    pub total_bytes: i64,
    pub group_count: isize,
}

impl crate::service::port::TopicStoragePort for MemoryStorageAdapter {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        MemoryStorageAdapter::create_topic(self, name, partitions, config)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        MemoryStorageAdapter::delete_topic(self, name)
    }
    fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        MemoryStorageAdapter::list_topics(self)
    }
    fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        MemoryStorageAdapter::get_topic(self, name)
    }
    fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        MemoryStorageAdapter::get_topic_by_id(self, topic_id)
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        MemoryStorageAdapter::add_partitions(self, name, new_count)
    }
}

impl crate::service::port::RecordStoragePort for MemoryStorageAdapter {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        MemoryStorageAdapter::append(self, topic, partition, records, required_acks)
    }
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        MemoryStorageAdapter::fetch(self, topic, partition, offset, max_bytes)
    }
    fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        MemoryStorageAdapter::delete_records(self, topic, partition, before_offset)
    }
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        MemoryStorageAdapter::get_partition_info(self, topic, partition)
    }
}

impl crate::service::port::GroupStoragePort for MemoryStorageAdapter {
    fn save_group(&mut self, group: crate::domain::ConsumerGroup) -> Result<(), String> {
        MemoryStorageAdapter::save_group(self, group)
    }
    fn load_group(&mut self, group_id: String) -> Result<crate::domain::ConsumerGroup, String> {
        MemoryStorageAdapter::load_group(self, group_id)
    }
    fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        MemoryStorageAdapter::delete_group(self, group_id)
    }
    fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String> {
        MemoryStorageAdapter::list_groups(self)
    }
}

impl crate::service::port::OffsetStoragePort for MemoryStorageAdapter {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        MemoryStorageAdapter::commit_offsets(self, group_id, offsets)
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        MemoryStorageAdapter::fetch_offsets(self, group_id, partitions)
    }
    fn list_group_offsets(&mut self, group_id: String) -> Vec<(String, i32, i64)> {
        let mut out = Vec::new();
        if let Some(offs) = self.offsets.get(&group_id) {
            for (k, v) in offs {
                if let Some((topic, p)) = k.rsplit_once(':') {
                    if let Ok(partition) = p.parse::<i32>() {
                        out.push((topic.to_string(), partition, *v));
                    }
                }
            }
        }
        out.sort();
        out
    }
}

impl crate::service::port::SharePartitionPort for MemoryStorageAdapter {
    fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        MemoryStorageAdapter::save_share_partition_state(self, state)
    }
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        MemoryStorageAdapter::load_share_partition_state(self, group_id, topic_name, partition)
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        MemoryStorageAdapter::delete_share_partition_state(self, group_id, topic_name, partition)
    }
    fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        MemoryStorageAdapter::load_all_share_partition_states(self, group_id)
    }
}

impl crate::service::port::StorageHealthPort for MemoryStorageAdapter {
    fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        MemoryStorageAdapter::health_check(self)
    }
    fn get_storage_capability(&mut self) -> crate::domain::StorageCapability {
        MemoryStorageAdapter::get_storage_capability(self)
    }
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        MemoryStorageAdapter::get_cluster_metadata_port(self)
    }
}

impl crate::service::port::StoragePort for MemoryStorageAdapter {}
