// Record append/fetch over S3 log segments.

use crate::domain::{AppendResult, FetchResult, Record};
use crate::infra::storage::plugins::s3::{
    decode_partition_index, decode_stored_records, encode_partition_index,
    encode_stored_records_with_index, CachedPartitionIndex, LogSegment, PartitionIndex,
    StoredRecord, TopicPartitionBuffer,
};

fn now_ms_ar() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn get_partition_append_lock(&mut self, _partition_key: String) -> std::sync::Mutex<()> {
        std::sync::Mutex::new(())
    }
    pub fn reserve_offsets(&mut self, partition_key: String, count: isize) -> i64 {
        let parts: Vec<&str> = partition_key.split(':').collect();
        if parts.len() != 2 {
            return 0;
        }
        let topic = parts[0].to_string();
        let partition = parts[1].parse::<isize>().unwrap_or(0);
        let mut index = self
            .get_partition_index(topic.clone(), partition)
            .unwrap_or_else(|_| PartitionIndex::empty(&topic, partition));
        let base = index.high_watermark;
        index.high_watermark += count.max(0) as i64;
        let key = self.partition_index_key(topic, partition);
        let data = encode_partition_index(&index);
        let _ = self.put_object(key.clone(), data);
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index,
                etag,
                cached_at: now_ms_ar(),
            },
        );
        base
    }
    pub fn append_to_iceberg_if_enabled(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        base_offset: i64,
    ) {
        if self.is_iceberg_enabled() {
            let _ = self.append_to_iceberg(topic, partition, records, base_offset);
        }
    }
    pub fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        required_acks: i16,
    ) -> Result<AppendResult, String> {
        let meta = self.get_topic(topic.clone())?;
        if partition < 0 || partition >= meta.partition_count {
            return Err("partition out of range".to_string());
        }
        let partition_key = format!("{}:{}", topic, partition);
        let count = records.len() as isize;
        let base_offset = self.reserve_offsets(partition_key.clone(), count);
        let (stored, bytes) = self.create_stored_records(records.clone(), base_offset);
        let _ = bytes;
        if required_acks == 0 {
            self.append_async(partition_key, stored, 0);
        } else {
            self.append_sync(
                topic.clone(),
                partition,
                partition_key,
                stored,
                required_acks,
            )?;
        }
        self.append_to_iceberg_if_enabled(topic, partition, records, base_offset);
        Ok(AppendResult {
            base_offset,
            log_append_time: now_ms_ar(),
            log_start_offset: 0,
            record_count: count,
        })
    }
    pub fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<FetchResult, String> {
        let index = self.get_partition_index(topic.clone(), partition)?;
        let segments: Vec<LogSegment> = index
            .log_segments
            .iter()
            .filter(|s| s.end_offset >= offset)
            .cloned()
            .collect();
        let effective = offset.max(index.earliest_offset);
        let mut stored = self.fetch_from_segments(segments, effective, max_bytes);
        let partition_key = format!("{}:{}", topic, partition);
        let remaining = if max_bytes > 0 {
            let used: isize = stored
                .iter()
                .map(|r| (r.key.len() + r.value.len()) as isize)
                .sum();
            (max_bytes - used).max(0)
        } else {
            max_bytes
        };
        if stored.len() == 0 || remaining > 0 {
            let buffered = self.fetch_from_buffer(partition_key, offset, remaining);
            for r in buffered {
                if !stored.iter().any(|x| x.offset == r.offset) {
                    stored.push(r);
                }
            }
        }
        stored.sort_by_key(|r| r.offset);
        let (records, _, first_offset) = to_domain_records(stored);
        Ok(FetchResult {
            records,
            first_offset,
            high_watermark: index.high_watermark,
            last_stable_offset: index.high_watermark,
            log_start_offset: index.earliest_offset,
        })
    }
    pub fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        let mut index = self.get_partition_index(topic.clone(), partition)?;
        index.earliest_offset = before_offset;
        let (keep, drop): (Vec<LogSegment>, Vec<LogSegment>) = index
            .log_segments
            .into_iter()
            .partition(|s| s.end_offset >= before_offset);
        for s in &drop {
            let _ = self.delete_object(s.key.clone());
        }
        index.log_segments = keep;
        let key = self.partition_index_key(topic, partition);
        let data = encode_partition_index(&index);
        self.put_object(key.clone(), data)?;
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index,
                etag,
                cached_at: now_ms_ar(),
            },
        );
        Ok(())
    }
    pub fn create_stored_records(
        &mut self,
        records: Vec<Record>,
        base_offset: i64,
    ) -> (Vec<StoredRecord>, i64) {
        let now = now_ms_ar();
        let mut out = Vec::new();
        let mut bytes = 0i64;
        for (i, r) in records.into_iter().enumerate() {
            bytes += (r.key.len() + r.value.len()) as i64;
            out.push(StoredRecord {
                offset: base_offset + i as i64,
                timestamp: if r.timestamp == 0 { now } else { r.timestamp },
                key: r.key,
                value: r.value,
                headers: r.headers,
                compression_type: r.compression_type,
            });
        }
        (out, bytes)
    }
    pub fn append_async(
        &mut self,
        partition_key: String,
        stored_records: Vec<StoredRecord>,
        bytes_to_add: i64,
    ) {
        let buf = self
            .topic_partition_buffers
            .entry(partition_key)
            .or_insert_with(|| TopicPartitionBuffer {
                records: Vec::new(),
                current_size_bytes: 0,
            });
        buf.records.extend(stored_records);
        buf.current_size_bytes += bytes_to_add.max(0);
    }
    pub fn append_sync(
        &mut self,
        topic: String,
        partition: isize,
        _partition_key: String,
        stored_records: Vec<StoredRecord>,
        _required_acks: i16,
    ) -> Result<(), String> {
        if stored_records.is_empty() {
            return Ok(());
        }
        let base_offset = stored_records[0].offset;
        let end_offset = stored_records
            .last()
            .map(|r| r.offset + 1)
            .unwrap_or(base_offset + 1);
        let (data, record_index) = encode_stored_records_with_index(stored_records);
        let segment_key = self.log_segment_key(topic.clone(), partition, base_offset, end_offset);
        let size = data.len() as isize;
        self.put_object(segment_key.clone(), data)?;
        self.update_index_with_segment(
            topic,
            partition,
            segment_key,
            base_offset,
            end_offset,
            size,
            record_index,
        )
    }
    pub fn fetch_from_segments(
        &mut self,
        segments: Vec<LogSegment>,
        fetch_offset: i64,
        max_bytes: isize,
    ) -> Vec<StoredRecord> {
        let mut out = Vec::new();
        let mut used = 0isize;
        for seg in segments {
            let Ok((data, _)) = self.get_object(seg.key.clone(), 0, -1) else {
                continue;
            };
            let recs = decode_stored_records(data);
            for r in recs {
                if r.offset < fetch_offset {
                    continue;
                }
                let size = (r.key.len() + r.value.len()) as isize;
                if max_bytes > 0 && used + size > max_bytes && !out.is_empty() {
                    return out;
                }
                used += size;
                out.push(r);
            }
        }
        out
    }
    pub fn fetch_from_buffer(
        &mut self,
        partition_key: String,
        fetch_offset: i64,
        remaining_bytes: isize,
    ) -> Vec<StoredRecord> {
        let Some(buf) = self.topic_partition_buffers.get(&partition_key) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut used = 0isize;
        for r in buf.records.iter().filter(|r| r.offset >= fetch_offset) {
            let size = (r.key.len() + r.value.len()) as isize;
            if remaining_bytes > 0 && used + size > remaining_bytes && !out.is_empty() {
                break;
            }
            used += size;
            out.push(r.clone());
        }
        out
    }

    pub(crate) fn update_index_with_segment(
        &mut self,
        topic: String,
        partition: isize,
        segment_key: String,
        base_offset: i64,
        end_offset: i64,
        segment_size: isize,
        record_index: Vec<crate::infra::storage::plugins::s3::RecordIndex>,
    ) -> Result<(), String> {
        let mut index = self
            .get_partition_index(topic.clone(), partition)
            .unwrap_or_else(|_| PartitionIndex::empty(&topic, partition));
        index.high_watermark = index.high_watermark.max(end_offset);
        index.log_segments.push(LogSegment {
            start_offset: base_offset,
            end_offset,
            key: segment_key,
            size_bytes: segment_size as i64,
            created_at: now_ms_ar(),
            record_index,
        });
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
                cached_at: now_ms_ar(),
            },
        );
        Ok(())
    }
}

pub fn to_domain_records(stored: Vec<StoredRecord>) -> (Vec<Record>, isize, i64) {
    let first_offset = stored.first().map(|r| r.offset).unwrap_or(0);
    let bytes: isize = stored
        .iter()
        .map(|r| (r.key.len() + r.value.len()) as isize)
        .sum();
    let records = stored
        .into_iter()
        .map(|r| Record {
            key: r.key,
            value: r.value,
            headers: r.headers,
            timestamp: r.timestamp,
            compression_type: r.compression_type,
            is_control_record: false,
            control_type: crate::domain::ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        })
        .collect();
    (records, bytes, first_offset)
}
