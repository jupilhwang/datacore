// @generated from src/infra/storage/plugins/postgres/adapter_record.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn inc_append(&mut self, record_count: i64) {
        todo!()
    }
    pub fn inc_append_query(&mut self, elapsed_ms: i64) {
        todo!()
    }
    pub fn inc_fetch(&mut self) {
        todo!()
    }
    pub fn inc_fetch_done(&mut self, record_count: i64, elapsed_ms: i64) {
        todo!()
    }
    pub fn build_record_insert_params(
        &self,
        topic_name: String,
        partition: isize,
        start_offset: i64,
        records: Vec<crate::domain::Record>,
        default_time: i64,
    ) -> Vec<String> {
        todo!()
    }
    pub fn decode_record_rows(&self, rows: Vec<serde_json::Value>) -> Vec<crate::domain::Record> {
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
    pub fn fetch(
        &mut self,
        topic_name: String,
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
