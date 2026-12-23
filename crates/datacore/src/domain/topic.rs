// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct Topic {
    pub name: String,
    pub partition_count: isize,
    pub replication_factor: isize,
    pub config: TopicConfig,
    pub is_internal: bool,
}

#[derive(Clone, Debug)]
pub struct TopicConfig {
    pub retention_ms: i64,
    pub retention_bytes: i64,
    pub segment_bytes: i64,
    pub cleanup_policy: String,
    pub min_insync_replicas: isize,
    pub max_message_bytes: isize,
    pub compression_type: String,
}

#[derive(Clone, Debug)]
pub struct TopicMetadata {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partition_count: isize,
    pub config: std::collections::HashMap<String, String>,
    pub is_internal: bool,
}
