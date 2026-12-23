// Sync-append linger buffering.

use crate::infra::storage::plugins::s3::StoredRecord;
use std::sync::mpsc::Sender;

fn now_ms_sl() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn add_to_sync_linger_buffer(
        &mut self,
        partition_key: String,
        records: Vec<StoredRecord>,
        ch: Sender<LingerResult>,
    ) -> bool {
        let size: i64 = records
            .iter()
            .map(|r| (r.key.len() + r.value.len()) as i64)
            .sum();
        let buf = self
            .sync_linger
            .buffers
            .entry(partition_key)
            .or_insert_with(|| SyncLingerBuffer {
                records: Vec::new(),
                channels: Vec::new(),
                created_at: now_ms_sl(),
                size_bytes: 0,
            });
        buf.records.extend(records);
        buf.channels.push(ch);
        buf.size_bytes += size;
        buf.size_bytes >= self.config.batch_max_bytes || self.config.sync_linger_ms <= 0
    }
    pub fn drain_sync_linger_buffer(&mut self, partition_key: String) -> SyncLingerBuffer {
        self.sync_linger
            .buffers
            .remove(&partition_key)
            .unwrap_or(SyncLingerBuffer {
                records: Vec::new(),
                channels: Vec::new(),
                created_at: now_ms_sl(),
                size_bytes: 0,
            })
    }
    pub fn get_expired_sync_linger_keys(&self) -> Vec<String> {
        let now = now_ms_sl();
        self.sync_linger
            .buffers
            .iter()
            .filter(|(_, b)| now - b.created_at >= self.config.sync_linger_ms.max(0) as i64)
            .map(|(k, _)| k.clone())
            .collect()
    }
    pub fn sync_append_immediate(
        &mut self,
        topic: String,
        partition: isize,
        stored_records: Vec<StoredRecord>,
        required_acks: i16,
    ) -> Result<(), String> {
        let partition_key = format!("{}:{}", topic, partition);
        self.append_sync(
            topic,
            partition,
            partition_key,
            stored_records,
            required_acks,
        )
    }
    pub fn flush_sync_linger_buffer(
        &mut self,
        topic: String,
        partition: isize,
        buf: SyncLingerBuffer,
    ) {
        let base_offset = buf.records.first().map(|r| r.offset).unwrap_or(0);
        let partition_key = format!("{}:{}", topic, partition);
        let result = self.append_sync(topic, partition, partition_key, buf.records, -1);
        let (err, base) = match result {
            Ok(()) => (None, base_offset),
            Err(e) => (
                Some(Box::new(std::io::Error::new(std::io::ErrorKind::Other, e))
                    as Box<dyn std::error::Error + Send + Sync>),
                base_offset,
            ),
        };
        notify_sync_linger_waiters(
            buf.channels,
            LingerResult {
                err,
                base_offset: base,
            },
        );
    }
    pub fn sync_linger_worker(&mut self) {
        for key in self.get_expired_sync_linger_keys() {
            let buf = self.drain_sync_linger_buffer(key.clone());
            let parts: Vec<&str> = key.split(':').collect();
            if parts.len() == 2 {
                let partition = parts[1].parse::<isize>().unwrap_or(0);
                self.flush_sync_linger_buffer(parts[0].to_string(), partition, buf);
            }
        }
    }
    pub fn drain_all_sync_linger_buffers(&mut self) {
        let keys: Vec<String> = self.sync_linger.buffers.keys().cloned().collect();
        for key in keys {
            let buf = self.drain_sync_linger_buffer(key.clone());
            let parts: Vec<&str> = key.split(':').collect();
            if parts.len() == 2 {
                let partition = parts[1].parse::<isize>().unwrap_or(0);
                self.flush_sync_linger_buffer(parts[0].to_string(), partition, buf);
            }
        }
    }
}

pub struct LingerResult {
    pub err: Option<Box<dyn std::error::Error + Send + Sync>>,
    pub base_offset: i64,
}

pub struct SyncLingerBuffer {
    pub records: Vec<StoredRecord>,
    pub channels: Vec<Sender<LingerResult>>,
    pub created_at: i64,
    pub size_bytes: i64,
}

pub fn notify_sync_linger_waiters(channels: Vec<Sender<LingerResult>>, result: LingerResult) {
    let base_offset = result.base_offset;
    let has_err = result.err.is_some();
    for ch in channels {
        let err = if has_err {
            Some(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "sync append failed",
            )) as Box<dyn std::error::Error + Send + Sync>)
        } else {
            None
        };
        let _ = ch.send(LingerResult { err, base_offset });
    }
}

pub struct SyncLingerFlushItem {
    pub partition_key: String,
    pub buffer: SyncLingerBuffer,
}
