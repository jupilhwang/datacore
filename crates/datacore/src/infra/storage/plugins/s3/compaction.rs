// Log segment compaction.

use crate::infra::storage::plugins::s3::{
    build_merged_record_index, encode_partition_index, CachedPartitionIndex, LogSegment,
    PartitionIndex,
};

fn now_ms_cp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn compaction_worker(&mut self) {
        let _ = self.compact_all_partitions();
    }
    pub fn compact_all_partitions(&mut self) -> Result<(), String> {
        let topics = self.list_topics()?;
        let keys = self.collect_partition_keys(topics);
        for key in keys {
            let parts: Vec<&str> = key.split(':').collect();
            if parts.len() == 2 {
                if let Ok(partition) = parts[1].parse::<isize>() {
                    let _ = self.compact_partition(parts[0].to_string(), partition);
                }
            }
        }
        Ok(())
    }
    pub fn collect_partition_keys(&self, topics: Vec<crate::domain::TopicMetadata>) -> Vec<String> {
        let mut keys = Vec::new();
        for t in topics {
            for p in 0..t.partition_count.max(0) {
                keys.push(format!("{}:{}", t.name, p));
            }
        }
        keys
    }
    pub fn compact_partitions_sequential(&mut self, partition_keys: Vec<String>) {
        for key in partition_keys {
            let parts: Vec<&str> = key.split(':').collect();
            if parts.len() == 2 {
                if let Ok(partition) = parts[1].parse::<isize>() {
                    let _ = self.compact_partition(parts[0].to_string(), partition);
                }
            }
        }
    }
    pub fn compact_partitions_parallel(&mut self, partition_keys: Vec<String>) {
        self.compact_partitions_sequential(partition_keys);
    }
    pub fn identify_segments_to_compact(&self, index: PartitionIndex) -> (Vec<LogSegment>, i64) {
        let segments = index.log_segments;
        if segments.len() < self.min_segment_count_to_compact.max(1) as usize {
            return (Vec::new(), 0);
        }
        let mut selected = Vec::new();
        let mut total = 0i64;
        for seg in &segments {
            if total >= self.config.target_segment_bytes.max(1) {
                break;
            }
            total += seg.size_bytes;
            selected.push(seg.clone());
        }
        if selected.len() < 2 {
            (Vec::new(), 0)
        } else {
            (selected, total)
        }
    }
    pub fn try_compact_with_server_side(
        &mut self,
        topic: String,
        partition: isize,
        index: PartitionIndex,
        segments: Vec<LogSegment>,
    ) -> Result<(), String> {
        self.merge_segments_server_side(topic, partition, index, segments)
    }
    pub fn compact_partition(&mut self, topic: String, partition: isize) -> Result<(), String> {
        let index = self.get_partition_index(topic.clone(), partition)?;
        let (segments, total_size) = self.identify_segments_to_compact(index.clone());
        if segments.is_empty() {
            return Ok(());
        }
        self.record_compaction_start();
        let start = now_ms_cp();
        let result = if self.config.use_server_side_copy {
            self.try_compact_with_server_side(
                topic.clone(),
                partition,
                index.clone(),
                segments.clone(),
            )
        } else {
            self.merge_segments(topic.clone(), partition, index.clone(), segments.clone())
        };
        match result {
            Ok(()) => {
                self.record_compaction_success(start, total_size);
                Ok(())
            }
            Err(e) => {
                self.record_compaction_error();
                Err(e)
            }
        }
    }
    pub fn merge_segments(
        &mut self,
        topic: String,
        partition: isize,
        index: PartitionIndex,
        segments: Vec<LogSegment>,
    ) -> Result<(), String> {
        let mut all_records = Vec::new();
        for seg in &segments {
            let (data, _) = self.get_object(seg.key.clone(), 0, -1)?;
            all_records.extend(crate::infra::storage::plugins::s3::decode_stored_records(
                data,
            ));
        }
        let merged_data = crate::infra::storage::plugins::s3::encode_stored_records(all_records);
        let new_segment =
            self.create_merged_segment(topic.clone(), partition, segments.clone(), merged_data)?;
        self.update_index_with_merged_segment(
            topic,
            partition,
            index,
            segments.clone(),
            new_segment,
        )?;
        self.delete_segments_parallel(segments);
        Ok(())
    }
    pub fn download_segments_parallel(
        &mut self,
        segments: Vec<LogSegment>,
    ) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        for seg in segments {
            let (data, _) = self.get_object(seg.key, 0, -1)?;
            out.extend_from_slice(&data);
        }
        Ok(out)
    }
    pub fn create_merged_segment(
        &mut self,
        topic: String,
        partition: isize,
        segments: Vec<LogSegment>,
        merged_data: Vec<u8>,
    ) -> Result<LogSegment, String> {
        let start = segments.iter().map(|s| s.start_offset).min().unwrap_or(0);
        let end = segments.iter().map(|s| s.end_offset).max().unwrap_or(start);
        let key = self.log_segment_key(topic, partition, start, end);
        let size = merged_data.len() as i64;
        self.put_object(key.clone(), merged_data)?;
        let record_index = build_merged_record_index(segments);
        Ok(LogSegment {
            start_offset: start,
            end_offset: end,
            key,
            size_bytes: size,
            created_at: now_ms_cp(),
            record_index,
        })
    }
    pub fn update_index_with_merged_segment(
        &mut self,
        topic: String,
        partition: isize,
        mut index: PartitionIndex,
        old_segments: Vec<LogSegment>,
        new_segment: LogSegment,
    ) -> Result<(), String> {
        let old_keys: Vec<String> = old_segments.iter().map(|s| s.key.clone()).collect();
        index.log_segments.retain(|s| !old_keys.contains(&s.key));
        index.log_segments.push(new_segment.clone());
        index.log_segments.sort_by_key(|s| s.start_offset);
        index.high_watermark = index.high_watermark.max(new_segment.end_offset);
        let key = self.partition_index_key(topic, partition);
        let data = encode_partition_index(&index);
        self.put_object(key.clone(), data)?;
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index,
                etag,
                cached_at: now_ms_cp(),
            },
        );
        Ok(())
    }
    pub fn delete_segments_parallel(&mut self, segments: Vec<LogSegment>) {
        for seg in segments {
            let _ = self.delete_object(seg.key);
        }
    }
}

pub const max_consecutive_failures: i64 = 5;
pub const failure_backoff_duration: i64 = 300000000000;
pub const compaction_sequential_threshold: i64 = 3;
pub const max_compaction_concurrent: i64 = 10;
pub const compaction_size_threshold_divisor: i64 = 2;

pub struct SegmentDownloadResult {
    pub index: isize,
    pub data: Vec<u8>,
    pub error_msg: String,
}
