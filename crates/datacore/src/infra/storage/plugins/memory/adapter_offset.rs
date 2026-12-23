// Memory adapter offset operations.

use crate::domain::{OffsetFetchResult, PartitionOffset, TopicPartition};

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_offset_commit(&mut self, count: i64) {
        self.metrics.offset_commit_count += count;
    }
    pub fn inc_offset_fetch(&mut self, count: i64) {
        self.metrics.offset_fetch_count += count;
    }
    pub fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        if group_id.is_empty() {
            self.metrics.error_count += 1;
            return Err("group_id is required".to_string());
        }
        let entry = self.offsets.entry(group_id).or_default();
        let count = offsets.len() as i64;
        for o in offsets {
            entry.insert(format!("{}:{}", o.topic, o.partition), o.offset);
        }
        self.inc_offset_commit(count);
        Ok(())
    }
    pub fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<OffsetFetchResult>, String> {
        let count = partitions.len() as i64;
        let group = self.offsets.get(&group_id);
        let results: Vec<OffsetFetchResult> = partitions
            .into_iter()
            .map(|p| {
                let offset = group
                    .and_then(|m| m.get(&format!("{}:{}", p.topic, p.partition)).copied())
                    .unwrap_or(-1);
                OffsetFetchResult {
                    topic: p.topic,
                    partition: p.partition,
                    offset,
                    metadata: String::new(),
                    error_code: 0,
                }
            })
            .collect();
        self.inc_offset_fetch(count);
        Ok(results)
    }
}
