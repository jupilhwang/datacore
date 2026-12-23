// @generated from src/domain/topic.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct Topic {
    pub name: String,
    pub partition_count: i32,
    pub replication_factor: i32,
    pub config: TopicConfig,
    pub is_internal: bool,
}

pub struct TopicConfig {
    pub retention_ms: i64,
    pub retention_bytes: i64,
    pub segment_bytes: i64,
    pub cleanup_policy: String,
    pub min_insync_replicas: i32,
    pub max_message_bytes: i32,
    pub compression_type: String,
}

pub struct TopicMetadata {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partition_count: i32,
    pub config: std::collections::HashMap<String, String>,
    pub is_internal: bool,
}
