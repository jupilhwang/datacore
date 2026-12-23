// DataCore Rust implementation.

pub trait TopicStoragePort {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String>;
    fn delete_topic(&mut self, name: String) -> Result<(), String>;
    fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String>;
    fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String>;
    fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String>;
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String>;
}

pub trait RecordStoragePort {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String>;
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String>;
    fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String>;
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String>;
}

pub trait GroupStoragePort {
    fn save_group(&mut self, group: crate::domain::ConsumerGroup) -> Result<(), String>;
    fn load_group(&mut self, group_id: String) -> Result<crate::domain::ConsumerGroup, String>;
    fn delete_group(&mut self, group_id: String) -> Result<(), String>;
    fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String>;
}

pub trait OffsetStoragePort {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String>;
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String>;
    fn list_group_offsets(&mut self, _group_id: String) -> Vec<(String, i32, i64)> {
        Vec::new()
    }
}

pub trait SharePartitionPort {
    fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String>;
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState>;
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String>;
    fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState>;
}

pub trait StorageHealthPort {
    fn health_check(&mut self) -> Result<HealthStatus, String>;
    fn get_storage_capability(&mut self) -> crate::domain::StorageCapability;
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>>;
}

pub trait StoragePort:
    TopicStoragePort
    + RecordStoragePort
    + GroupStoragePort
    + OffsetStoragePort
    + SharePartitionPort
    + StorageHealthPort
    + Send
{
}

pub enum HealthStatus {
    healthy,
    degraded,
    unhealthy,
}
