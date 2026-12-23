// @generated from src/infra/storage/plugins/memory/adapter_record.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_append(&mut self, record_count: isize) {
        todo!()
    }
    pub fn inc_append_bytes(&mut self, bytes: i64) {
        todo!()
    }
    pub fn inc_fetch(&mut self) {
        todo!()
    }
    pub fn inc_fetch_records(&mut self, count: i64) {
        todo!()
    }
    pub fn append(
        &mut self,
        topic_name: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        todo!()
    }
    pub fn append_mmap(
        &mut self,
        topic: Box<crate::infra::storage::plugins::memory::TopicStore>,
        partition: isize,
        records: Vec<crate::domain::Record>,
    ) -> Result<crate::domain::AppendResult, String> {
        todo!()
    }
    pub fn fetch(
        &mut self,
        topic_name: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        todo!()
    }
    pub fn fetch_mmap(
        &mut self,
        topic: Box<crate::infra::storage::plugins::memory::TopicStore>,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        todo!()
    }
    pub fn delete_records(
        &mut self,
        topic_name: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn get_partition_info(
        &mut self,
        topic_name: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        todo!()
    }
}
