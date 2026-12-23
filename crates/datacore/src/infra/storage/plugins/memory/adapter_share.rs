// DataCore Rust implementation.

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        todo!()
    }
    pub fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        todo!()
    }
}
