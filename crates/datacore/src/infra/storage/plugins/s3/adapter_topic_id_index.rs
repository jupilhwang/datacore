// Persistent topic id index helpers.

use serde_json::Value;
use std::collections::HashMap;

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn topic_id_index_key(&self) -> String {
        self.s3_key("topic_id_index.json")
    }
    pub fn save_topic_id_index(&mut self, idx: HashMap<String, String>) {
        let data = encode_topic_id_index(idx);
        let key = self.topic_id_index_key();
        let _ = self.put_object(key, data);
    }
    pub fn load_topic_id_index(&mut self) -> HashMap<String, String> {
        let key = self.topic_id_index_key();
        match self.get_object(key, 0, -1) {
            Ok((data, _)) => decode_topic_id_index(data),
            Err(_) => HashMap::new(),
        }
    }
    pub fn update_topic_id_index_on_create(&mut self, topic_id_hex: String, topic_name: String) {
        let existing = self.load_topic_id_index();
        let merged = merge_topic_id_index(existing, topic_id_hex, topic_name);
        self.save_topic_id_index(merged);
    }
    pub fn update_topic_id_index_on_delete(&mut self, topic_id_hex: String) {
        let existing = self.load_topic_id_index();
        let updated = remove_from_topic_id_index(existing, topic_id_hex);
        self.save_topic_id_index(updated);
    }
    pub fn populate_cache_from_topic_id_index(&mut self) {
        let idx = self.load_topic_id_index();
        for (id_hex, name) in idx {
            self.cache
                .topic_id_cache
                .insert(name.clone(), id_hex.clone());
            self.cache.topic_id_reverse_cache.insert(id_hex, name);
        }
    }
    pub fn lookup_topic_name_from_persistent_index(&mut self, topic_id_hex: String) -> String {
        let idx = self.load_topic_id_index();
        idx.get(&topic_id_hex).cloned().unwrap_or_default()
    }
    pub fn get_cached_topic_id_hex(&mut self, name: String) -> String {
        if let Some(hex) = self.cache.topic_id_cache.get(&name) {
            return hex.clone();
        }
        if let Some(cached) = self.cache.topic_cache.get(&name) {
            return cached
                .meta
                .topic_id
                .iter()
                .map(|b| format!("{:02x}", b))
                .collect();
        }
        let idx = self.load_topic_id_index();
        for (id, n) in idx {
            if n == name {
                return id;
            }
        }
        String::new()
    }
}

pub fn build_topic_metadata(
    name: String,
    topic_id: Vec<u8>,
    partitions: isize,
    config: crate::domain::TopicConfig,
) -> crate::domain::TopicMetadata {
    let mut cfg = HashMap::new();
    cfg.insert("retention.ms".to_string(), config.retention_ms.to_string());
    cfg.insert(
        "retention.bytes".to_string(),
        config.retention_bytes.to_string(),
    );
    cfg.insert(
        "segment.bytes".to_string(),
        config.segment_bytes.to_string(),
    );
    cfg.insert("cleanup.policy".to_string(), config.cleanup_policy);
    cfg.insert(
        "min.insync.replicas".to_string(),
        config.min_insync_replicas.to_string(),
    );
    cfg.insert(
        "max.message.bytes".to_string(),
        config.max_message_bytes.to_string(),
    );
    cfg.insert("compression.type".to_string(), config.compression_type);
    crate::domain::TopicMetadata {
        name,
        topic_id,
        partition_count: partitions,
        config: cfg,
        is_internal: false,
    }
}

pub fn encode_topic_id_index(idx: HashMap<String, String>) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!(idx)).unwrap_or_default()
}

pub fn decode_topic_id_index(data: Vec<u8>) -> HashMap<String, String> {
    let Ok(v) = serde_json::from_slice::<Value>(&data) else {
        return HashMap::new();
    };
    v.as_object()
        .map(|o| {
            o.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect()
        })
        .unwrap_or_default()
}

pub fn merge_topic_id_index(
    mut existing: HashMap<String, String>,
    topic_id_hex: String,
    topic_name: String,
) -> HashMap<String, String> {
    existing.insert(topic_id_hex, topic_name);
    existing
}

pub fn remove_from_topic_id_index(
    mut existing: HashMap<String, String>,
    topic_id_hex: String,
) -> HashMap<String, String> {
    existing.remove(&topic_id_hex);
    existing
}
