// DataCore Rust implementation.

impl S3Metrics {
    pub fn reset(&mut self) {
        *self = S3Metrics {
            flush_count: 0,
            flush_success_count: 0,
            flush_error_count: 0,
            flush_total_ms: 0,
            compaction_count: 0,
            compaction_success_count: 0,
            compaction_error_count: 0,
            compaction_total_ms: 0,
            compaction_bytes_merged: 0,
            s3_get_count: 0,
            s3_put_count: 0,
            s3_delete_count: 0,
            s3_list_count: 0,
            s3_error_count: 0,
            cache_hit_count: 0,
            cache_miss_count: 0,
            offset_commit_count: 0,
            offset_commit_success_count: 0,
            offset_commit_error_count: 0,
            offset_flush_count: 0,
            offset_flush_success_count: 0,
            offset_flush_error_count: 0,
            sync_append_count: 0,
            sync_append_success_count: 0,
            sync_append_error_count: 0,
            sync_append_total_ms: 0,
        };
    }
    pub fn get_summary(&self) -> String {
        format!(
            "[S3 Metrics] flush={} (ok={}, err={}), compaction={} (ok={}, bytes={}), s3_get={}, s3_put={}, s3_delete={}, s3_list={}, s3_error={}, cache_hit={}, cache_miss={}, offset_commit={}",
            self.flush_count, self.flush_success_count, self.flush_error_count,
            self.compaction_count, self.compaction_success_count, self.compaction_bytes_merged,
            self.s3_get_count, self.s3_put_count, self.s3_delete_count, self.s3_list_count,
            self.s3_error_count, self.cache_hit_count, self.cache_miss_count, self.offset_commit_count
        )
    }
}

impl S3StorageAdapter {
    pub fn set_iceberg_config(
        &mut self,
        config: crate::infra::storage::plugins::s3::IcebergConfig,
    ) {
        self.iceberg.config = config;
    }
    pub fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        Ok(crate::service::port::HealthStatus::healthy)
    }
    pub fn get_storage_capability(&self) -> crate::domain::StorageCapability {
        crate::domain::StorageCapability {
            name: "s3".to_string(),
            supports_multi_broker: true,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: true,
            is_distributed: true,
        }
    }
    pub fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        crate::infra::storage::plugins::s3::new_s3_cluster_metadata_with_config(self.config.clone())
            .ok()
            .map(|a| a as Box<dyn crate::service::port::ClusterMetadataPort>)
    }
    pub fn topic_metadata_key(&self, name: String) -> String {
        self.s3_key(&format!("topics/{}/metadata.json", name))
    }
    pub fn partition_index_key(&self, topic: String, partition: isize) -> String {
        self.s3_key(&format!(
            "topics/{}/partitions/{}/index.json",
            topic, partition
        ))
    }
    pub fn log_segment_key(&self, topic: String, partition: isize, start: i64, end: i64) -> String {
        self.s3_key(&format!(
            "topics/{}/partitions/{}/segments/{}-{}.log",
            topic, partition, start, end
        ))
    }
    pub fn group_key(&self, group_id: String) -> String {
        self.s3_key(&format!("groups/{}/group.json", group_id))
    }
    pub fn offset_key(&self, group_id: String, topic: String, partition: isize) -> String {
        self.s3_key(&format!(
            "groups/{}/offsets/{}/{}.json",
            group_id, topic, partition
        ))
    }
    pub fn share_partition_key(&self, group_id: String, topic: String, partition: isize) -> String {
        self.s3_key(&format!("share/{}/{}/{}.json", group_id, topic, partition))
    }
    pub fn start_workers(&mut self) {
        self.is_running_flag = 1;
        self.flush_pending_messages();
        self.flush_pending_offsets();
        self.flush_all_pending_indexes();
    }
    pub fn stop_workers(&mut self) {
        self.is_running_flag = 0;
        self.flush_pending_messages();
        self.flush_pending_offsets();
        self.flush_all_pending_indexes();
    }
    pub fn get_metrics(&mut self) -> S3Metrics {
        self.metrics_collector.data.clone()
    }
    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics_collector.data.get_summary()
    }
    pub fn reset_metrics(&mut self) {
        self.metrics_collector.data.reset();
    }
    pub fn record_cache_hit(&mut self) {
        self.metrics_collector.data.cache_hit_count += 1;
    }
    pub fn record_cache_miss(&mut self) {
        self.metrics_collector.data.cache_miss_count += 1;
    }
    pub fn record_sync_append_error(&mut self) {
        self.metrics_collector.data.sync_append_error_count += 1;
    }
    pub fn record_sync_append_put(&mut self) {
        self.metrics_collector.data.s3_put_count += 1;
    }
    pub fn record_sync_append_index_error(&mut self) {
        self.metrics_collector.data.s3_error_count += 1;
    }
    pub fn record_sync_append_success(&mut self, elapsed_ms: i64) {
        self.metrics_collector.data.sync_append_count += 1;
        self.metrics_collector.data.sync_append_success_count += 1;
        self.metrics_collector.data.sync_append_total_ms += elapsed_ms;
    }
    pub fn record_flush_start(&mut self) {
        self.metrics_collector.data.flush_count += 1;
    }
    pub fn record_flush_error(&mut self) {
        self.metrics_collector.data.flush_error_count += 1;
    }
    pub fn record_flush_s3_error(&mut self) {
        self.metrics_collector.data.s3_error_count += 1;
    }
    pub fn record_flush_put(&mut self) {
        self.metrics_collector.data.s3_put_count += 1;
    }
    pub fn record_flush_success(&mut self, start_time: i64) {
        self.metrics_collector.data.flush_success_count += 1;
        self.metrics_collector.data.flush_total_ms += (now_ms() - start_time).max(0);
    }
    pub fn record_compaction_start(&mut self) {
        self.metrics_collector.data.compaction_count += 1;
    }
    pub fn record_compaction_error(&mut self) {
        self.metrics_collector.data.compaction_error_count += 1;
    }
    pub fn record_compaction_success(&mut self, start_time: i64, total_size: i64) {
        self.metrics_collector.data.compaction_success_count += 1;
        self.metrics_collector.data.compaction_total_ms += (now_ms() - start_time).max(0);
        self.metrics_collector.data.compaction_bytes_merged += total_size;
    }
    pub fn record_s3_error(&mut self) {
        self.metrics_collector.data.s3_error_count += 1;
    }
    pub fn build_object_url(&self, key: String) -> String {
        let k = key.trim_start_matches('/');
        if self.config.use_path_style || !self.config.endpoint.is_empty() {
            let ep = if self.config.endpoint.is_empty() {
                format!("https://s3.{}.amazonaws.com", self.config.region)
            } else {
                self.config.endpoint.trim_end_matches('/').to_string()
            };
            if self.config.use_path_style || !self.config.endpoint.is_empty() {
                return format!("{}/{}/{}", ep, self.config.bucket_name, k);
            }
        }
        format!(
            "https://{}.s3.{}.amazonaws.com/{}",
            self.config.bucket_name, self.config.region, k
        )
    }
}

pub const max_topic_name_length: i64 = 255;

pub const max_partition_count: i64 = 10000;

pub const topic_cache_ttl: i64 = 180000000000;

pub const group_cache_ttl: i64 = 30000000000;

pub const iceberg_cache_ttl: i64 = 300000000000;

pub const iceberg_cache_max_entries: i64 = 100;

pub const record_overhead_bytes: i64 = 30;

pub const fetch_size_multiplier: i64 = 2;

pub const fetch_offset_estimate_divisor: i64 = 100;

pub const max_offset_commit_buffer: i64 = 100;

pub const max_offset_commit_concurrent: i64 = 50;

pub const max_fetch_concurrent: i64 = 16;

pub const s3_capability: &'static str = "";

#[derive(Clone, Debug)]
pub struct S3Config {
    pub bucket_name: String,
    pub region: String,
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub prefix: String,
    pub max_retries: isize,
    pub retry_delay_ms: isize,
    pub use_path_style: bool,
    pub timezone: String,
    pub batch_timeout_ms: isize,
    pub batch_max_bytes: i64,
    pub min_flush_bytes: isize,
    pub max_flush_skip_count: isize,
    pub compaction_interval_ms: isize,
    pub target_segment_bytes: i64,
    pub index_cache_ttl_ms: isize,
    pub broker_id: i32,
    pub cluster_id: String,
    pub offset_batch_enabled: bool,
    pub offset_flush_interval_ms: isize,
    pub offset_flush_threshold_count: isize,
    pub index_batch_size: isize,
    pub index_flush_interval_ms: isize,
    pub sync_linger_ms: isize,
    pub use_server_side_copy: bool,
}

pub struct S3CacheManager {
    pub topic_cache: std::collections::HashMap<String, CachedTopic>,
    pub topic_id_cache: std::collections::HashMap<String, String>,
    pub topic_id_reverse_cache: std::collections::HashMap<String, String>,
    pub group_cache: std::collections::HashMap<String, CachedGroup>,
    pub offset_cache: std::collections::HashMap<String, std::collections::HashMap<String, i64>>,
    pub topic_index_cache:
        std::collections::HashMap<String, crate::infra::storage::plugins::s3::CachedPartitionIndex>,
    pub topic_lock: std::sync::RwLock<()>,
    pub group_lock: std::sync::RwLock<()>,
    pub offset_lock: std::sync::RwLock<()>,
}

pub struct S3MetricsCollector {
    pub data: S3Metrics,
    pub mu: std::sync::Mutex<()>,
}

pub struct S3OffsetBatcher {
    pub buffers:
        std::collections::HashMap<String, crate::infra::storage::plugins::s3::OffsetGroupBuffer>,
    pub buffer_lock: std::sync::Mutex<()>,
}

pub struct S3IcebergManager {
    pub writers:
        std::collections::HashMap<String, Box<crate::infra::storage::plugins::s3::IcebergWriter>>,
    pub mu: std::sync::RwLock<()>,
    pub config: crate::infra::storage::plugins::s3::IcebergConfig,
}

pub struct S3SyncLinger {
    pub buffers:
        std::collections::HashMap<String, crate::infra::storage::plugins::s3::SyncLingerBuffer>,
    pub mu: std::sync::Mutex<()>,
}

pub struct S3StorageAdapter {
    pub config: S3Config,
    pub cache: S3CacheManager,
    pub metrics_collector: S3MetricsCollector,
    pub offset_batcher: S3OffsetBatcher,
    pub iceberg: S3IcebergManager,
    pub sync_linger: S3SyncLinger,
    pub topic_partition_buffers:
        std::collections::HashMap<String, crate::infra::storage::plugins::s3::TopicPartitionBuffer>,
    pub buffer_lock: std::sync::RwLock<()>,
    pub index_update_lock: std::sync::Mutex<()>,
    pub is_flushing_flag: i64,
    pub flush_skip_counts: std::collections::HashMap<String, isize>,
    pub pending_index_updates:
        std::collections::HashMap<String, Vec<crate::infra::storage::plugins::s3::LogSegment>>,
    pub index_flush_counter: std::collections::HashMap<String, isize>,
    pub index_flush_lock: std::sync::Mutex<()>,
    pub last_index_flush_at: i64,
    pub is_running_flag: i64,
    pub worker_start_mu: std::sync::Mutex<()>,
    pub worker_wg: serde_json::Value,
    pub min_segment_count_to_compact: isize,
    pub partition_append_locks: std::collections::HashMap<String, std::sync::Mutex<()>>,
    pub partition_append_mu: std::sync::Mutex<()>,
    pub signing_key_cache: crate::infra::storage::plugins::s3::CachedSigningKey,
    pub signing_key_lock: std::sync::Mutex<()>,
    pub object_store: std::collections::HashMap<String, Vec<u8>>,
    pub object_etags: std::collections::HashMap<String, String>,
    pub object_last_modified: std::collections::HashMap<String, i64>,
    pub share_states:
        std::collections::HashMap<(String, String, i32), crate::domain::SharePartitionState>,
}

#[derive(Clone, Debug)]
pub struct CachedTopic {
    pub meta: crate::domain::TopicMetadata,
    pub etag: String,
    pub cached_at: i64,
}

#[derive(Clone, Debug)]
pub struct CachedGroup {
    pub group: crate::domain::ConsumerGroup,
    pub etag: String,
    pub cached_at: i64,
}

#[derive(Clone, Debug)]
pub struct S3Metrics {
    pub flush_count: i64,
    pub flush_success_count: i64,
    pub flush_error_count: i64,
    pub flush_total_ms: i64,
    pub compaction_count: i64,
    pub compaction_success_count: i64,
    pub compaction_error_count: i64,
    pub compaction_total_ms: i64,
    pub compaction_bytes_merged: i64,
    pub s3_get_count: i64,
    pub s3_put_count: i64,
    pub s3_delete_count: i64,
    pub s3_list_count: i64,
    pub s3_error_count: i64,
    pub cache_hit_count: i64,
    pub cache_miss_count: i64,
    pub offset_commit_count: i64,
    pub offset_commit_success_count: i64,
    pub offset_commit_error_count: i64,
    pub offset_flush_count: i64,
    pub offset_flush_success_count: i64,
    pub offset_flush_error_count: i64,
    pub sync_append_count: i64,
    pub sync_append_success_count: i64,
    pub sync_append_error_count: i64,
    pub sync_append_total_ms: i64,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl S3StorageAdapter {
    pub(crate) fn s3_key(&self, suffix: &str) -> String {
        let p = self.config.prefix.trim_matches('/');
        if p.is_empty() {
            suffix.to_string()
        } else {
            format!("{}/{}", p, suffix)
        }
    }
}

pub fn new_s3_adapter(config: S3Config) -> Result<Box<S3StorageAdapter>, String> {
    if config.bucket_name.is_empty() {
        return Err("s3 bucket_name is required".to_string());
    }
    Ok(Box::new(S3StorageAdapter {
        config,
        cache: S3CacheManager {
            topic_cache: std::collections::HashMap::new(),
            topic_id_cache: std::collections::HashMap::new(),
            topic_id_reverse_cache: std::collections::HashMap::new(),
            group_cache: std::collections::HashMap::new(),
            offset_cache: std::collections::HashMap::new(),
            topic_index_cache: std::collections::HashMap::new(),
            topic_lock: std::sync::RwLock::new(()),
            group_lock: std::sync::RwLock::new(()),
            offset_lock: std::sync::RwLock::new(()),
        },
        metrics_collector: S3MetricsCollector {
            data: S3Metrics {
                flush_count: 0,
                flush_success_count: 0,
                flush_error_count: 0,
                flush_total_ms: 0,
                compaction_count: 0,
                compaction_success_count: 0,
                compaction_error_count: 0,
                compaction_total_ms: 0,
                compaction_bytes_merged: 0,
                s3_get_count: 0,
                s3_put_count: 0,
                s3_delete_count: 0,
                s3_list_count: 0,
                s3_error_count: 0,
                cache_hit_count: 0,
                cache_miss_count: 0,
                offset_commit_count: 0,
                offset_commit_success_count: 0,
                offset_commit_error_count: 0,
                offset_flush_count: 0,
                offset_flush_success_count: 0,
                offset_flush_error_count: 0,
                sync_append_count: 0,
                sync_append_success_count: 0,
                sync_append_error_count: 0,
                sync_append_total_ms: 0,
            },
            mu: std::sync::Mutex::new(()),
        },
        offset_batcher: S3OffsetBatcher {
            buffers: std::collections::HashMap::new(),
            buffer_lock: std::sync::Mutex::new(()),
        },
        iceberg: S3IcebergManager {
            writers: std::collections::HashMap::new(),
            mu: std::sync::RwLock::new(()),
            config: crate::infra::storage::plugins::s3::IcebergConfig {
                enabled: false,
                format: "parquet".to_string(),
                compression: "snappy".to_string(),
                write_mode: "append".to_string(),
                partition_by: Vec::new(),
                max_rows_per_file: 1000000,
                max_file_size_mb: 128,
                schema_evolution: true,
                format_version: 2,
            },
        },
        sync_linger: S3SyncLinger {
            buffers: std::collections::HashMap::new(),
            mu: std::sync::Mutex::new(()),
        },
        topic_partition_buffers: std::collections::HashMap::new(),
        buffer_lock: std::sync::RwLock::new(()),
        index_update_lock: std::sync::Mutex::new(()),
        is_flushing_flag: 0,
        flush_skip_counts: std::collections::HashMap::new(),
        pending_index_updates: std::collections::HashMap::new(),
        index_flush_counter: std::collections::HashMap::new(),
        index_flush_lock: std::sync::Mutex::new(()),
        last_index_flush_at: now_ms(),
        is_running_flag: 0,
        worker_start_mu: std::sync::Mutex::new(()),
        worker_wg: serde_json::Value::Null,
        min_segment_count_to_compact: 4,
        partition_append_locks: std::collections::HashMap::new(),
        partition_append_mu: std::sync::Mutex::new(()),
        signing_key_cache: crate::infra::storage::plugins::s3::CachedSigningKey {
            key: Vec::new(),
            date_day: String::new(),
        },
        signing_key_lock: std::sync::Mutex::new(()),
        object_store: std::collections::HashMap::new(),
        object_etags: std::collections::HashMap::new(),
        object_last_modified: std::collections::HashMap::new(),
        share_states: std::collections::HashMap::new(),
    }))
}

pub fn from_storage_config(cfg: crate::config::S3StorageConfig) -> S3Config {
    S3Config {
        bucket_name: cfg.bucket,
        region: cfg.region,
        endpoint: cfg.endpoint,
        access_key: cfg.access_key,
        secret_key: cfg.secret_key,
        prefix: cfg.prefix,
        max_retries: 3,
        retry_delay_ms: 100,
        use_path_style: true,
        timezone: cfg.timezone,
        batch_timeout_ms: cfg.batch_timeout_ms,
        batch_max_bytes: cfg.batch_max_bytes,
        min_flush_bytes: cfg.min_flush_bytes,
        max_flush_skip_count: cfg.max_flush_skip_count,
        compaction_interval_ms: cfg.compaction_interval_ms,
        target_segment_bytes: cfg.target_segment_bytes,
        index_cache_ttl_ms: cfg.index_cache_ttl_ms,
        broker_id: 1,
        cluster_id: "default".to_string(),
        offset_batch_enabled: cfg.offset_batch_enabled,
        offset_flush_interval_ms: cfg.offset_flush_interval_ms,
        offset_flush_threshold_count: cfg.offset_flush_threshold_count,
        index_batch_size: cfg.index_batch_size,
        index_flush_interval_ms: cfg.index_flush_interval_ms,
        sync_linger_ms: cfg.sync_linger_ms,
        use_server_side_copy: cfg.use_server_side_copy,
    }
}

pub fn new_s3_adapter_from_storage_config(
    s3_cfg: crate::config::S3StorageConfig,
    broker_id: i32,
    cluster_id: String,
) -> Result<Box<S3StorageAdapter>, String> {
    let mut cfg = from_storage_config(s3_cfg);
    cfg.broker_id = broker_id;
    cfg.cluster_id = cluster_id;
    new_s3_adapter(cfg)
}

pub fn generate_topic_id(name: String) -> Vec<u8> {
    let mut h1: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        h1 ^= b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&h1.to_be_bytes());
    out.extend_from_slice(&(h1 ^ nanos.rotate_left(7)).to_be_bytes());
    out
}

impl crate::service::port::TopicStoragePort for S3StorageAdapter {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        S3StorageAdapter::create_topic(self, name, partitions, config)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        S3StorageAdapter::delete_topic(self, name)
    }
    fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        S3StorageAdapter::list_topics(self)
    }
    fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        S3StorageAdapter::get_topic(self, name)
    }
    fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        S3StorageAdapter::get_topic_by_id(self, topic_id)
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        S3StorageAdapter::add_partitions(self, name, new_count)
    }
}

impl crate::service::port::RecordStoragePort for S3StorageAdapter {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        S3StorageAdapter::append(self, topic, partition, records, required_acks)
    }
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        S3StorageAdapter::fetch(self, topic, partition, offset, max_bytes)
    }
    fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        S3StorageAdapter::delete_records(self, topic, partition, before_offset)
    }
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        S3StorageAdapter::get_partition_info(self, topic, partition)
    }
}

impl crate::service::port::GroupStoragePort for S3StorageAdapter {
    fn save_group(&mut self, group: crate::domain::ConsumerGroup) -> Result<(), String> {
        S3StorageAdapter::save_group(self, group)
    }
    fn load_group(&mut self, group_id: String) -> Result<crate::domain::ConsumerGroup, String> {
        S3StorageAdapter::load_group(self, group_id)
    }
    fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        S3StorageAdapter::delete_group(self, group_id)
    }
    fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String> {
        S3StorageAdapter::list_groups(self)
    }
}

impl crate::service::port::OffsetStoragePort for S3StorageAdapter {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        S3StorageAdapter::commit_offsets(self, group_id, offsets)
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        S3StorageAdapter::fetch_offsets(self, group_id, partitions)
    }
}

impl crate::service::port::SharePartitionPort for S3StorageAdapter {
    fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        S3StorageAdapter::save_share_partition_state(self, state)
    }
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        S3StorageAdapter::load_share_partition_state(self, group_id, topic_name, partition)
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        S3StorageAdapter::delete_share_partition_state(self, group_id, topic_name, partition)
    }
    fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        S3StorageAdapter::load_all_share_partition_states(self, group_id)
    }
}

impl crate::service::port::StorageHealthPort for S3StorageAdapter {
    fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        S3StorageAdapter::health_check(self)
    }
    fn get_storage_capability(&mut self) -> crate::domain::StorageCapability {
        S3StorageAdapter::get_storage_capability(self)
    }
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        S3StorageAdapter::get_cluster_metadata_port(self)
    }
}

impl crate::service::port::StoragePort for S3StorageAdapter {}
