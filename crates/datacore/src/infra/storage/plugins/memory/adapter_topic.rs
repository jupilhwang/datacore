// DataCore Rust implementation.

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_topic_create(&mut self) {
        todo!()
    }
    pub fn inc_topic_delete(&mut self) {
        todo!()
    }
    pub fn inc_topic_lookup(&mut self) {
        todo!()
    }
    pub fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        todo!()
    }
    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        todo!()
    }
    pub fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        todo!()
    }
    pub fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        todo!()
    }
    pub fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        todo!()
    }
    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        todo!()
    }
}
