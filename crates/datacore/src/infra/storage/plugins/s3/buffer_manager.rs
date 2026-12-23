// Partition buffer flush management.

use crate::infra::storage::plugins::s3::{
    encode_stored_records_with_index, RecordIndex, StoredRecord,
};

fn now_ms_bm() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn collect_flush_batches(&mut self) -> (Vec<FlushBatch>, isize) {
        let keys: Vec<String> = self.topic_partition_buffers.keys().cloned().collect();
        let mut batches = Vec::new();
        let mut total = 0isize;
        for key in keys {
            let should = self
                .topic_partition_buffers
                .get(&key)
                .map(|b| {
                    b.current_size_bytes >= self.config.min_flush_bytes.max(0) as i64
                        || !b.records.is_empty()
                })
                .unwrap_or(false);
            if should {
                let records = self.extract_flush_buffer(key.clone());
                if !records.is_empty() {
                    total += records.len() as isize;
                    batches.push(FlushBatch { key, records });
                }
            }
        }
        (batches, total)
    }
    pub fn extract_flush_buffer(&mut self, partition_key: String) -> Vec<StoredRecord> {
        match self.topic_partition_buffers.remove(&partition_key) {
            Some(b) => b.records,
            None => Vec::new(),
        }
    }
    pub fn async_flush_partition(&mut self, partition_key: String) -> Result<(), String> {
        let data = self.extract_flush_buffer(partition_key.clone());
        if data.is_empty() {
            return Ok(());
        }
        self.flush_buffer_to_s3(partition_key, data)
    }
    pub fn flush_worker(&mut self) {
        self.flush_pending_messages();
    }
    pub fn flush_pending_messages(&mut self) {
        let (batches, _) = self.collect_flush_batches();
        for b in batches {
            if let Err(_) = self.flush_buffer_to_s3(b.key.clone(), b.records.clone()) {
                self.restore_failed_message_buffer(b.key, b.records);
            }
        }
    }
    pub fn restore_failed_message_buffer(&mut self, key: String, buffer_data: Vec<StoredRecord>) {
        let buf = self
            .topic_partition_buffers
            .entry(key)
            .or_insert_with(|| TopicPartitionBuffer {
                records: Vec::new(),
                current_size_bytes: 0,
            });
        let size: i64 = buffer_data
            .iter()
            .map(|r| (r.key.len() + r.value.len()) as i64)
            .sum();
        let mut combined = buffer_data;
        combined.extend(buf.records.clone());
        buf.records = combined;
        buf.current_size_bytes += size;
    }
    pub fn flush_buffer_to_s3(
        &mut self,
        partition_key: String,
        buffer_data: Vec<StoredRecord>,
    ) -> Result<(), String> {
        if buffer_data.is_empty() {
            return Ok(());
        }
        self.record_flush_start();
        let start = now_ms_bm();
        let parts: Vec<&str> = partition_key.split(':').collect();
        if parts.len() != 2 {
            self.record_flush_error();
            return Err(format!("invalid partition key: {}", partition_key));
        }
        let topic = parts[0].to_string();
        let partition = parts[1].parse::<isize>().map_err(|_| {
            self.record_flush_error();
            "invalid partition".to_string()
        })?;
        let base = buffer_data[0].offset;
        let end = buffer_data.last().map(|r| r.offset + 1).unwrap_or(base + 1);
        let (encoded, record_index) = encode_stored_records_with_index(buffer_data);
        let key = self.log_segment_key(topic.clone(), partition, base, end);
        match self.put_object(key.clone(), encoded.clone()) {
            Ok(()) => {
                self.record_flush_put();
                match self.update_index_with_segment(
                    topic,
                    partition,
                    key,
                    base,
                    end,
                    encoded.len() as isize,
                    record_index,
                ) {
                    Ok(()) => {
                        self.record_flush_success(start);
                        Ok(())
                    }
                    Err(e) => {
                        self.record_flush_error();
                        Err(e)
                    }
                }
            }
            Err(e) => {
                self.record_flush_s3_error();
                self.record_flush_error();
                Err(e)
            }
        }
    }
    pub fn update_partition_index_with_segment(
        &mut self,
        topic: String,
        partition: isize,
        segment_key: String,
        base_offset: i64,
        end_offset: i64,
        segment_size: isize,
        record_index: Vec<RecordIndex>,
    ) -> Result<(), String> {
        self.update_index_with_segment(
            topic,
            partition,
            segment_key,
            base_offset,
            end_offset,
            segment_size,
            record_index,
        )
    }
}

pub struct TopicPartitionBuffer {
    pub records: Vec<StoredRecord>,
    pub current_size_bytes: i64,
}

pub struct FlushBatch {
    pub key: String,
    pub records: Vec<StoredRecord>,
}
