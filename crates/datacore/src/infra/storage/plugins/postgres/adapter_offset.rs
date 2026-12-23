// DataCore Rust implementation.

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn build_offset_commit_params(
        &self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Vec<String> {
        todo!()
    }
    pub fn build_offset_upsert_query(&self, offset_count: isize) -> String {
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
