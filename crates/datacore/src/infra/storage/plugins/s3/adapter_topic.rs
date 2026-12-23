// Topic management over the S3 object store.

use crate::infra::storage::plugins::s3::{
    build_topic_metadata, encode_partition_index, generate_topic_id, CachedTopic, PartitionIndex,
};

fn now_ms_at() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn topic_to_json(t: &crate::domain::TopicMetadata) -> serde_json::Value {
    serde_json::json!({
        "name": t.name,
        "topic_id": t.topic_id,
        "partition_count": t.partition_count,
        "config": t.config,
        "is_internal": t.is_internal,
    })
}

pub(crate) fn topic_from_json(v: &serde_json::Value) -> crate::domain::TopicMetadata {
    crate::domain::TopicMetadata {
        name: v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        topic_id: v
            .get("topic_id")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_u64().map(|n| n as u8))
                    .collect()
            })
            .unwrap_or_default(),
        partition_count: v
            .get("partition_count")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as isize,
        config: v
            .get("config")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                    .collect()
            })
            .unwrap_or_default(),
        is_internal: v
            .get("is_internal")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
    }
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        crate::infra::storage::plugins::s3::validate_identifier(name.clone(), "topic".to_string())?;
        if partitions <= 0
            || partitions > crate::infra::storage::plugins::s3::max_partition_count as isize
        {
            return Err("invalid partition count".to_string());
        }
        if self.cache.topic_cache.contains_key(&name) {
            return Err(format!("topic already exists: {}", name));
        }
        let topic_id = generate_topic_id(name.clone());
        let meta = build_topic_metadata(name.clone(), topic_id.clone(), partitions, config);
        let id_hex: String = topic_id.iter().map(|b| format!("{:02x}", b)).collect();
        let key = self.topic_metadata_key(name.clone());
        let data = topic_to_json(&meta).to_string().into_bytes();
        let etag = self.put_object(key, data).map(|_| {
            self.object_etags
                .get(&self.topic_metadata_key(name.clone()))
                .cloned()
                .unwrap_or_default()
        })?;
        self.cache.topic_cache.insert(
            name.clone(),
            CachedTopic {
                meta: meta.clone(),
                etag,
                cached_at: now_ms_at(),
            },
        );
        self.cache
            .topic_id_cache
            .insert(name.clone(), id_hex.clone());
        self.cache
            .topic_id_reverse_cache
            .insert(id_hex.clone(), name.clone());
        self.update_topic_id_index_on_create(id_hex, name.clone());
        self.initialize_partition_indices(name, partitions)?;
        Ok(meta)
    }

    pub fn initialize_partition_indices(
        &mut self,
        topic_name: String,
        num_partitions: isize,
    ) -> Result<(), String> {
        for p in 0..num_partitions.max(0) {
            let key = self.partition_index_key(topic_name.clone(), p);
            let index = PartitionIndex::empty(&topic_name, p);
            let data = encode_partition_index(&index);
            let _ = self.put_object(key.clone(), data);
            self.cache.topic_index_cache.insert(
                key,
                crate::infra::storage::plugins::s3::CachedPartitionIndex {
                    index,
                    etag: String::new(),
                    cached_at: now_ms_at(),
                },
            );
        }
        Ok(())
    }

    pub fn clear_topic_caches(&mut self, name: String) {
        self.cache.topic_cache.remove(&name);
        if let Some(id) = self.cache.topic_id_cache.remove(&name) {
            self.cache.topic_id_reverse_cache.remove(&id);
        }
    }

    pub fn clear_topic_partition_buffers(&mut self, name: String) {
        let prefix = format!("{}:", name);
        self.topic_partition_buffers
            .retain(|k, _| !k.starts_with(&prefix));
    }

    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        if !self.cache.topic_cache.contains_key(&name) {
            if self.get_topic(name.clone()).is_err() {
                return Err(format!("topic not found: {}", name));
            }
        }
        let id_hex = self.get_cached_topic_id_hex(name.clone());
        self.clear_topic_caches(name.clone());
        self.clear_topic_partition_buffers(name.clone());
        let prefix = self.s3_key(&format!("topics/{}/", name));
        self.delete_objects_with_prefix(prefix)?;
        let idx_prefix = self.s3_key(&format!("topics/{}/", name));
        let keys: Vec<String> = self
            .cache
            .topic_index_cache
            .keys()
            .filter(|k| k.starts_with(&idx_prefix))
            .cloned()
            .collect();
        for k in keys {
            self.cache.topic_index_cache.remove(&k);
        }
        if !id_hex.is_empty() {
            self.update_topic_id_index_on_delete(id_hex);
        }
        Ok(())
    }

    pub fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        if self.cache.topic_cache.is_empty() {
            let prefix = self.s3_key("topics/");
            let keys: Vec<String> = self
                .object_store
                .keys()
                .filter(|k| k.starts_with(&prefix) && k.ends_with("/metadata.json"))
                .cloned()
                .collect();
            for key in keys {
                if let Ok((data, etag)) = self.get_object(key, 0, -1) {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&data) {
                        let meta = topic_from_json(&v);
                        let name = meta.name.clone();
                        self.cache.topic_cache.insert(
                            name,
                            CachedTopic {
                                meta,
                                etag,
                                cached_at: now_ms_at(),
                            },
                        );
                    }
                }
            }
        }
        let mut list: Vec<_> = self
            .cache
            .topic_cache
            .values()
            .map(|c| c.meta.clone())
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(list)
    }

    pub fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        if let Some(cached) = self.cache.topic_cache.get(&name) {
            return Ok(cached.meta.clone());
        }
        let key = self.topic_metadata_key(name.clone());
        let (data, etag) = self.get_object(key, 0, -1)?;
        let v: serde_json::Value = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        let meta = topic_from_json(&v);
        self.cache.topic_cache.insert(
            name.clone(),
            CachedTopic {
                meta: meta.clone(),
                etag,
                cached_at: now_ms_at(),
            },
        );
        Ok(meta)
    }

    pub fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        let id_hex: String = topic_id.iter().map(|b| format!("{:02x}", b)).collect();
        if let Some(name) = self.cache.topic_id_reverse_cache.get(&id_hex).cloned() {
            return self.get_topic(name);
        }
        if let Some(cached) = self
            .cache
            .topic_cache
            .values()
            .find(|c| c.meta.topic_id == topic_id)
        {
            return Ok(cached.meta.clone());
        }
        let name = self.lookup_topic_name_from_persistent_index(id_hex);
        if name.is_empty() {
            return Err("topic not found".to_string());
        }
        self.get_topic(name)
    }

    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        let mut meta = self.get_topic(name.clone())?;
        if new_count <= meta.partition_count {
            return Err("new partition count must be greater".to_string());
        }
        let old = meta.partition_count;
        meta.partition_count = new_count;
        let key = self.topic_metadata_key(name.clone());
        let data = topic_to_json(&meta).to_string().into_bytes();
        let _ = self.put_object(key.clone(), data);
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.topic_cache.insert(
            name.clone(),
            CachedTopic {
                meta,
                etag,
                cached_at: now_ms_at(),
            },
        );
        for p in old..new_count {
            let key = self.partition_index_key(name.clone(), p);
            if self.cache.topic_index_cache.contains_key(&key)
                || self.object_store.contains_key(&key)
            {
                continue;
            }
            let index = PartitionIndex::empty(&name, p);
            let data = encode_partition_index(&index);
            let _ = self.put_object(key.clone(), data);
            self.cache.topic_index_cache.insert(
                key,
                crate::infra::storage::plugins::s3::CachedPartitionIndex {
                    index,
                    etag: String::new(),
                    cached_at: now_ms_at(),
                },
            );
        }
        Ok(())
    }

    pub fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        let meta = self.get_topic(topic.clone())?;
        if partition < 0 || partition >= meta.partition_count {
            return Err("partition out of range".to_string());
        }
        let index = self.get_partition_index(topic.clone(), partition)?;
        Ok(crate::domain::PartitionInfo {
            topic,
            partition,
            earliest_offset: index.earliest_offset,
            latest_offset: index.high_watermark,
            high_watermark: index.high_watermark,
        })
    }
}
