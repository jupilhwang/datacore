// @generated from src/infra/storage/plugins/s3/sync_linger.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn add_to_sync_linger_buffer(
        &mut self,
        partition_key: String,
        records: Vec<crate::infra::storage::plugins::s3::StoredRecord>,
        ch: std::sync::mpsc::Sender<LingerResult>,
    ) -> bool {
        todo!()
    }
    pub fn drain_sync_linger_buffer(&mut self, partition_key: String) -> SyncLingerBuffer {
        todo!()
    }
    pub fn get_expired_sync_linger_keys(&self) -> Vec<String> {
        todo!()
    }
    pub fn sync_append_immediate(
        &mut self,
        topic: String,
        partition: isize,
        stored_records: Vec<crate::infra::storage::plugins::s3::StoredRecord>,
        required_acks: i16,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn flush_sync_linger_buffer(
        &mut self,
        topic: String,
        partition: isize,
        buf: SyncLingerBuffer,
    ) {
        todo!()
    }
    pub fn sync_linger_worker(&mut self) {
        todo!()
    }
    pub fn drain_all_sync_linger_buffers(&mut self) {
        todo!()
    }
}

pub struct LingerResult {
    pub err: Option<Box<dyn std::error::Error + Send + Sync>>,
    pub base_offset: i64,
}

pub struct SyncLingerBuffer {
    pub records: Vec<crate::infra::storage::plugins::s3::StoredRecord>,
    pub channels: Vec<std::sync::mpsc::Sender<LingerResult>>,
    pub created_at: i64,
    pub size_bytes: i64,
}

pub fn notify_sync_linger_waiters(
    channels: Vec<std::sync::mpsc::Sender<LingerResult>>,
    result: LingerResult,
) {
    todo!()
}

pub struct SyncLingerFlushItem {
    pub partition_key: String,
    pub buffer: SyncLingerBuffer,
}
