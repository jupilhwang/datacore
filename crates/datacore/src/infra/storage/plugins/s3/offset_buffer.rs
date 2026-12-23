// Buffered offset commits flushed as snapshots.

use crate::infra::storage::plugins::s3::{
    encode_offset_snapshot, new_offset_snapshot, OffsetEntry, OffsetSnapshot,
};

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn buffer_offset(
        &mut self,
        group_id: String,
        offset: crate::domain::PartitionOffset,
    ) -> bool {
        let entry = OffsetEntry {
            offset: offset.offset,
            leader_epoch: offset.leader_epoch,
            metadata: offset.metadata,
            committed_at: now_ms_ob(),
        };
        let buf = self
            .offset_batcher
            .buffers
            .entry(group_id)
            .or_insert_with(|| OffsetGroupBuffer {
                offsets: std::collections::HashMap::new(),
                version: 1,
                dirty: false,
                dirty_count: 0,
                last_flush_at: now_ms_ob(),
            });
        buf.offsets
            .insert(format!("{}:{}", offset.topic, offset.partition), entry);
        buf.dirty = true;
        buf.dirty_count += 1;
        buf.dirty_count >= self.config.offset_flush_threshold_count as isize
    }
    pub fn get_buffered_offset(
        &self,
        group_id: String,
        topic: String,
        partition: isize,
    ) -> Option<i64> {
        self.offset_batcher
            .buffers
            .get(&group_id)
            .and_then(|b| b.offsets.get(&format!("{}:{}", topic, partition)))
            .map(|e| e.offset)
    }
    pub fn flush_pending_offsets(&mut self) {
        let groups: Vec<String> = self.offset_batcher.buffers.keys().cloned().collect();
        for group_id in groups {
            if let Some(buf) = self.offset_batcher.buffers.remove(&group_id) {
                if !buf.offsets.is_empty() {
                    let _ = self.flush_group_offsets(group_id, buf);
                }
            }
        }
    }
    pub fn flush_group_offsets(
        &mut self,
        group_id: String,
        buf: OffsetGroupBuffer,
    ) -> Result<(), String> {
        self.metrics_collector.data.offset_flush_count += 1;
        let mut snapshot = new_offset_snapshot(self.config.broker_id);
        snapshot.offsets = buf.offsets.clone();
        let data = encode_offset_snapshot(snapshot);
        let key = self.offset_snapshot_key(group_id.clone());
        match self.put_object(key, data) {
            Ok(()) => {
                self.metrics_collector.data.offset_flush_success_count += 1;
                let cache = self.cache.offset_cache.entry(group_id).or_default();
                for (k, e) in buf.offsets {
                    cache.insert(k, e.offset);
                }
                Ok(())
            }
            Err(e) => {
                self.metrics_collector.data.offset_flush_error_count += 1;
                Err(e)
            }
        }
    }
    pub fn restore_offset_buffer(&mut self, group_id: String, failed_buf: OffsetGroupBuffer) {
        let buf = self
            .offset_batcher
            .buffers
            .entry(group_id)
            .or_insert_with(|| OffsetGroupBuffer {
                offsets: std::collections::HashMap::new(),
                version: 1,
                dirty: false,
                dirty_count: 0,
                last_flush_at: now_ms_ob(),
            });
        merge_offset_entries(&mut buf.offsets, failed_buf.offsets);
        buf.dirty = true;
        buf.dirty_count += failed_buf.dirty_count;
    }
    pub fn offset_snapshot_key(&self, group_id: String) -> String {
        self.s3_key(&format!("groups/{}/offsets/snapshot.bin", group_id))
    }
}

fn now_ms_ob() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Clone, Debug)]
pub struct OffsetGroupBuffer {
    pub offsets: std::collections::HashMap<String, OffsetEntry>,
    pub version: i32,
    pub dirty: bool,
    pub dirty_count: isize,
    pub last_flush_at: i64,
}

pub fn merge_offset_entries(
    target: &mut std::collections::HashMap<String, OffsetEntry>,
    source: std::collections::HashMap<String, OffsetEntry>,
) {
    for (k, v) in source {
        let replace = target
            .get(&k)
            .map(|e| v.committed_at >= e.committed_at)
            .unwrap_or(true);
        if replace {
            target.insert(k, v);
        }
    }
}

impl OffsetSnapshot {
    pub fn new(broker_id: i32) -> OffsetSnapshot {
        new_offset_snapshot(broker_id)
    }
}
