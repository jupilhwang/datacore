// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct ShareGroupHeartbeatRequest {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub rack_id: String,
    pub subscribed_topic_names: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct ShareGroupHeartbeatResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub assignment: Option<ShareGroupAssignment>,
}

#[derive(Clone, Debug)]
pub struct ShareGroupAssignment {
    pub topic_partitions: Vec<ShareGroupTopicPartitions>,
}

#[derive(Clone, Debug)]
pub struct ShareGroupTopicPartitions {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchRequest {
    pub group_id: String,
    pub member_id: String,
    pub share_session_epoch: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub max_records: i32,
    pub batch_size: i32,
    pub topics: Vec<ShareFetchTopic>,
    pub forgotten_topics: Vec<ShareForgottenTopic>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchTopic {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ShareFetchPartition>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchPartition {
    pub partition_index: i32,
    pub acknowledgement_batches: Vec<ShareAcknowledgementBatch>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgementBatch {
    pub first_offset: i64,
    pub last_offset: i64,
    pub acknowledge_types: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ShareForgottenTopic {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: String,
    pub acquisition_lock_timeout_ms: i32,
    pub responses: Vec<ShareFetchTopicResponse>,
    pub node_endpoints: Vec<ShareNodeEndpoint>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchTopicResponse {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ShareFetchPartitionResponse>,
}

#[derive(Clone, Debug)]
pub struct ShareFetchPartitionResponse {
    pub partition_index: i32,
    pub error_code: i16,
    pub error_message: String,
    pub acknowledge_error_code: i16,
    pub acknowledge_error_message: String,
    pub current_leader: ShareLeaderIdAndEpoch,
    pub records: Vec<u8>,
    pub acquired_records: Vec<ShareAcquiredRecords>,
}

#[derive(Clone, Debug)]
pub struct ShareLeaderIdAndEpoch {
    pub leader_id: i32,
    pub leader_epoch: i32,
}

#[derive(Clone, Debug)]
pub struct ShareAcquiredRecords {
    pub first_offset: i64,
    pub last_offset: i64,
    pub delivery_count: i16,
}

#[derive(Clone, Debug)]
pub struct ShareNodeEndpoint {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgeRequest {
    pub group_id: String,
    pub member_id: String,
    pub share_session_epoch: i32,
    pub topics: Vec<ShareAcknowledgeTopic>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgeTopic {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ShareAcknowledgePartition>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgePartition {
    pub partition_index: i32,
    pub acknowledgement_batches: Vec<ShareAcknowledgementBatch>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgeResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: String,
    pub responses: Vec<ShareAcknowledgeTopicResponse>,
    pub node_endpoints: Vec<ShareNodeEndpoint>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgeTopicResponse {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ShareAcknowledgePartitionResponse>,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgePartitionResponse {
    pub partition_index: i32,
    pub error_code: i16,
    pub error_message: String,
    pub current_leader: ShareLeaderIdAndEpoch,
}
