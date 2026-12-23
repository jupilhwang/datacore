// @generated from src/infra/storage/plugins/memory/adapter_offset.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_offset_commit(&mut self, count: i64) {
        todo!()
    }
    pub fn inc_offset_fetch(&mut self, count: i64) {
        todo!()
    }
    pub fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        todo!()
    }
}
