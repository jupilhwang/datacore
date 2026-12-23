// @generated from src/infra/protocol/kafka/share_group_state_types.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct StateBatch {
    pub first_offset: i64,
    pub last_offset: i64,
    pub delivery_state: i8,
    pub delivery_count: i16,
}

pub struct InitializeShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<InitializeShareGroupStateTopicData>,
}

pub struct InitializeShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<InitializeShareGroupStatePartitionData>,
}

pub struct InitializeShareGroupStatePartitionData {
    pub partition: i32,
    pub state_epoch: i32,
    pub start_offset: i64,
}

pub struct InitializeShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<InitializeShareGroupStateResult>,
}

pub struct InitializeShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

pub struct ReadShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<ReadShareGroupStateTopicData>,
}

pub struct ReadShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ReadShareGroupStatePartitionData>,
}

pub struct ReadShareGroupStatePartitionData {
    pub partition: i32,
    pub leader_epoch: i32,
}

pub struct ReadShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<ReadShareGroupStateTopicResult>,
}

pub struct ReadShareGroupStateTopicResult {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ReadShareGroupStatePartitionResult>,
}

pub struct ReadShareGroupStatePartitionResult {
    pub partition: i32,
    pub state_epoch: i32,
    pub start_offset: i64,
    pub state_batches: Vec<StateBatch>,
    pub error_code: i16,
    pub error_message: String,
}

pub struct WriteShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<WriteShareGroupStateTopicData>,
}

pub struct WriteShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<WriteShareGroupStatePartitionData>,
}

pub struct WriteShareGroupStatePartitionData {
    pub partition: i32,
    pub state_epoch: i32,
    pub leader_epoch: i32,
    pub start_offset: i64,
    pub delivery_complete_count: i32,
    pub state_batches: Vec<StateBatch>,
}

pub struct WriteShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<WriteShareGroupStateResult>,
}

pub struct WriteShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

pub struct DeleteShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<DeleteShareGroupStateTopicData>,
}

pub struct DeleteShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

pub struct DeleteShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DeleteShareGroupStateResult>,
}

pub struct DeleteShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}
