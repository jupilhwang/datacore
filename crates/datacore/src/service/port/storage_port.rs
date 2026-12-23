// @generated from src/service/port/storage_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait TopicStoragePort {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String>
    where
        Self: Sized;
    fn delete_topic(&mut self, name: String) -> Result<(), String>
    where
        Self: Sized;
    fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String>
    where
        Self: Sized;
    fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String>
    where
        Self: Sized;
    fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String>
    where
        Self: Sized;
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String>
    where
        Self: Sized;
}

pub trait RecordStoragePort {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String>
    where
        Self: Sized;
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String>
    where
        Self: Sized;
    fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String>
    where
        Self: Sized;
}

pub trait GroupStoragePort {
    fn save_group(&mut self, group: crate::domain::ConsumerGroup) -> Result<(), String>
    where
        Self: Sized;
    fn load_group(&mut self, group_id: String) -> Result<crate::domain::ConsumerGroup, String>
    where
        Self: Sized;
    fn delete_group(&mut self, group_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String>
    where
        Self: Sized;
}

pub trait OffsetStoragePort {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String>
    where
        Self: Sized;
}

pub trait SharePartitionPort {
    fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState>
    where
        Self: Sized;
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState>
    where
        Self: Sized;
}

pub trait StorageHealthPort {
    fn health_check(&mut self) -> Result<HealthStatus, String>
    where
        Self: Sized;
    fn get_storage_capability(&mut self) -> crate::domain::StorageCapability
    where
        Self: Sized;
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>>
    where
        Self: Sized;
}

pub trait StoragePort:
    TopicStoragePort
    + RecordStoragePort
    + GroupStoragePort
    + OffsetStoragePort
    + SharePartitionPort
    + StorageHealthPort
{
}

pub enum HealthStatus {
    healthy,
    degraded,
    unhealthy,
}
