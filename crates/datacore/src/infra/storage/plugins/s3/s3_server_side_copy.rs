// Server-side copy helpers.

use crate::infra::storage::plugins::s3::{LogSegment, PartitionIndex};

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn build_copy_source(&self, source_key: String) -> String {
        format!(
            "/{}/{}",
            self.config.bucket_name,
            source_key.trim_start_matches('/')
        )
    }
    pub fn merge_segments_server_side(
        &mut self,
        topic: String,
        partition: isize,
        index: PartitionIndex,
        segments: Vec<LogSegment>,
    ) -> Result<(), String> {
        if segments.is_empty() {
            return Ok(());
        }
        let mut all_records = Vec::new();
        for seg in &segments {
            let (d, _) = self.get_object(seg.key.clone(), 0, -1)?;
            all_records.extend(crate::infra::storage::plugins::s3::decode_stored_records(d));
        }
        let data = crate::infra::storage::plugins::s3::encode_stored_records(all_records);
        let start = segments.iter().map(|s| s.start_offset).min().unwrap_or(0);
        let end = segments.iter().map(|s| s.end_offset).max().unwrap_or(start);
        let key = self.log_segment_key(topic.clone(), partition, start, end);
        self.put_object(key.clone(), data.clone())?;
        let new_seg = LogSegment {
            start_offset: start,
            end_offset: end,
            key,
            size_bytes: data.len() as i64,
            created_at: now_ms_ssc(),
            record_index: Vec::new(),
        };
        self.update_index_with_merged_segment(topic, partition, index, segments, new_seg)
    }
    pub fn copy_object(&mut self, dest_key: String, source_key: String) -> Result<(), String> {
        let (data, _) = self.get_object(source_key, 0, -1)?;
        self.put_object(dest_key, data)
    }
}

fn now_ms_ssc() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn segments_support_server_side_copy() -> bool {
    true
}
