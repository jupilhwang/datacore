// Batched partition index updates.

use crate::infra::storage::plugins::s3::{
    encode_partition_index, CachedPartitionIndex, LogSegment, PartitionIndex,
};

fn now_ms_ibm() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn add_pending_index_segment(&mut self, partition_key: String, segment: LogSegment) {
        self.pending_index_updates
            .entry(partition_key.clone())
            .or_default()
            .push(segment);
        *self.index_flush_counter.entry(partition_key).or_insert(0) += 1;
    }
    pub fn should_flush_index(&self, partition_key: String) -> bool {
        let count = self
            .pending_index_updates
            .get(&partition_key)
            .map(|v| v.len())
            .unwrap_or(0);
        if count == 0 {
            return false;
        }
        if count >= self.config.index_batch_size.max(1) as usize {
            return true;
        }
        now_ms_ibm() - self.last_index_flush_at >= self.config.index_flush_interval_ms.max(1) as i64
    }
    pub fn drain_pending_index_segments(&mut self, partition_key: String) -> Vec<LogSegment> {
        self.index_flush_counter.remove(&partition_key);
        self.pending_index_updates
            .remove(&partition_key)
            .unwrap_or_default()
    }
    pub fn get_pending_index_partition_keys(&self) -> Vec<String> {
        self.pending_index_updates.keys().cloned().collect()
    }
    pub fn flush_all_pending_indexes(&mut self) {
        let keys = self.get_pending_index_partition_keys();
        for key in keys {
            let segments = self.drain_pending_index_segments(key.clone());
            if segments.is_empty() {
                continue;
            }
            let parts: Vec<&str> = key.split(':').collect();
            if parts.len() == 2 {
                if let Ok(partition) = parts[1].parse::<isize>() {
                    if self
                        .write_index_with_segments(
                            parts[0].to_string(),
                            partition,
                            segments.clone(),
                        )
                        .is_err()
                    {
                        self.restore_pending_index_segments(key, segments);
                    }
                }
            }
        }
        self.last_index_flush_at = now_ms_ibm();
    }
    pub fn write_index_with_segments(
        &mut self,
        topic: String,
        partition: isize,
        segments: Vec<LogSegment>,
    ) -> Result<(), String> {
        let mut index = self
            .get_partition_index(topic.clone(), partition)
            .unwrap_or_else(|_| PartitionIndex::empty(&topic, partition));
        for seg in segments {
            index.high_watermark = index.high_watermark.max(seg.end_offset);
            if !index.log_segments.iter().any(|s| s.key == seg.key) {
                index.log_segments.push(seg);
            }
        }
        index.log_segments.sort_by_key(|s| s.start_offset);
        let key = self.partition_index_key(topic, partition);
        let data = encode_partition_index(&index);
        self.put_object(key.clone(), data)?;
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index,
                etag,
                cached_at: now_ms_ibm(),
            },
        );
        Ok(())
    }
    pub fn restore_pending_index_segments(
        &mut self,
        partition_key: String,
        segments: Vec<LogSegment>,
    ) {
        let entry = self.pending_index_updates.entry(partition_key).or_default();
        for s in segments {
            entry.push(s);
        }
    }
    pub fn update_index_cache(&mut self, topic: String, partition: isize, index: PartitionIndex) {
        let key = self.partition_index_key(topic, partition);
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index,
                etag: String::new(),
                cached_at: now_ms_ibm(),
            },
        );
    }
}
