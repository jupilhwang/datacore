// PostgreSQL topic storage operations.

use super::adapter::{pg_state, topic_from_json, topic_to_json};
use serde_json::json;

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn inc_topic_create(&mut self) {
        self.metrics.topic_create_count += 1;
        self.metrics.query_count += 1;
    }
    pub fn inc_create_topic_query(&mut self, elapsed_ms: i64) {
        self.metrics.query_total_ms += elapsed_ms;
    }
    pub fn build_partition_metadata_params(
        &self,
        topic_name: String,
        partition_count: isize,
    ) -> Vec<String> {
        (0..partition_count.max(0))
            .map(|p| format!("{},{},{}", topic_name, p, p))
            .collect()
    }
    pub fn build_partition_metadata_range_params(
        &self,
        topic_name: String,
        start_partition: isize,
        end_partition: isize,
    ) -> Vec<String> {
        (start_partition..end_partition)
            .map(|p| format!("{},{},{}", topic_name, p, p))
            .collect()
    }
    pub fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        if name.is_empty() || partitions <= 0 {
            self.inc_error();
            return Err("invalid topic name or partition count".to_string());
        }
        {
            let state = pg_state(&mut self.pool);
            let topics = state.get_mut("topics").unwrap().as_object_mut().unwrap();
            if topics.contains_key(&name) {
                self.inc_error();
                return Err("topic already exists".to_string());
            }
        }
        let mut cfg_map = std::collections::HashMap::new();
        cfg_map.insert("retention.ms".to_string(), config.retention_ms.to_string());
        cfg_map.insert(
            "retention.bytes".to_string(),
            config.retention_bytes.to_string(),
        );
        cfg_map.insert(
            "segment.bytes".to_string(),
            config.segment_bytes.to_string(),
        );
        cfg_map.insert("cleanup.policy".to_string(), config.cleanup_policy);
        cfg_map.insert(
            "min.insync.replicas".to_string(),
            config.min_insync_replicas.to_string(),
        );
        cfg_map.insert(
            "max.message.bytes".to_string(),
            config.max_message_bytes.to_string(),
        );
        cfg_map.insert("compression.type".to_string(), config.compression_type);
        let meta = crate::domain::TopicMetadata {
            name: name.clone(),
            topic_id: name.as_bytes().to_vec(),
            partition_count: partitions,
            config: cfg_map,
            is_internal: false,
        };
        {
            let state = pg_state(&mut self.pool);
            let topics = state.get_mut("topics").unwrap().as_object_mut().unwrap();
            topics.insert(name.clone(), topic_to_json(&meta));
        }
        self.topic_cache.insert(name.clone(), meta.clone());
        self.topic_id_idx.insert(hex::encode(&meta.topic_id), name);
        self.inc_topic_create();
        Ok(meta)
    }
    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        let removed = {
            let state = pg_state(&mut self.pool);
            let topics = state.get_mut("topics").unwrap().as_object_mut().unwrap();
            let removed = topics.remove(&name);
            if let Some(recs) = state.get_mut("records").and_then(|x| x.as_object_mut()) {
                let prefix = format!("{}:", name);
                recs.retain(|k, _| !k.starts_with(&prefix));
            }
            removed
        };
        if removed.is_none() {
            self.inc_error();
            return Err("topic not found".to_string());
        }
        self.topic_cache.remove(&name);
        self.topic_id_idx.retain(|_, v| v != &name);
        self.metrics.topic_delete_count += 1;
        self.metrics.query_count += 1;
        Ok(())
    }
    pub fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        let state = pg_state(&mut self.pool);
        let mut list: Vec<crate::domain::TopicMetadata> = state
            .get("topics")
            .and_then(|x| x.as_object())
            .map(|o| o.values().filter_map(topic_from_json).collect())
            .unwrap_or_default();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(list)
    }
    pub fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        self.metrics.topic_lookup_count += 1;
        if let Some(t) = self.topic_cache.get(&name) {
            return Ok(t.clone());
        }
        let state = pg_state(&mut self.pool);
        let found = state
            .get("topics")
            .and_then(|x| x.as_object())
            .and_then(|o| o.get(&name))
            .and_then(topic_from_json);
        found.ok_or_else(|| "topic not found".to_string())
    }
    pub fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        let state = pg_state(&mut self.pool);
        let found = state
            .get("topics")
            .and_then(|x| x.as_object())
            .and_then(|o| {
                o.values()
                    .filter_map(topic_from_json)
                    .find(|t| t.topic_id == topic_id)
            });
        found.ok_or_else(|| "topic not found".to_string())
    }
    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        let state = pg_state(&mut self.pool);
        let Some(topic) = state
            .get_mut("topics")
            .and_then(|x| x.as_object_mut())
            .and_then(|o| o.get_mut(&name))
        else {
            return Err("topic not found".to_string());
        };
        let current = topic
            .get("partition_count")
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        if new_count <= current as isize {
            return Err("new partition count must be greater".to_string());
        }
        topic["partition_count"] = json!(new_count);
        if let Some(t) = self.topic_cache.get_mut(&name) {
            t.partition_count = new_count;
        }
        Ok(())
    }
}

mod hex {
    pub fn encode(data: &[u8]) -> String {
        data.iter().map(|b| format!("{:02x}", b)).collect()
    }
}
