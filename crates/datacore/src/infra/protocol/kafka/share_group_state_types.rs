// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct StateBatch {
    pub first_offset: i64,
    pub last_offset: i64,
    pub delivery_state: i8,
    pub delivery_count: i16,
}

#[derive(Clone, Debug)]
pub struct InitializeShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<InitializeShareGroupStateTopicData>,
}

#[derive(Clone, Debug)]
pub struct InitializeShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<InitializeShareGroupStatePartitionData>,
}

#[derive(Clone, Debug)]
pub struct InitializeShareGroupStatePartitionData {
    pub partition: i32,
    pub state_epoch: i32,
    pub start_offset: i64,
}

#[derive(Clone, Debug)]
pub struct InitializeShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<InitializeShareGroupStateResult>,
}

#[derive(Clone, Debug)]
pub struct InitializeShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<ReadShareGroupStateTopicData>,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ReadShareGroupStatePartitionData>,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStatePartitionData {
    pub partition: i32,
    pub leader_epoch: i32,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<ReadShareGroupStateTopicResult>,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStateTopicResult {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ReadShareGroupStatePartitionResult>,
}

#[derive(Clone, Debug)]
pub struct ReadShareGroupStatePartitionResult {
    pub partition: i32,
    pub state_epoch: i32,
    pub start_offset: i64,
    pub state_batches: Vec<StateBatch>,
    pub error_code: i16,
    pub error_message: String,
}

#[derive(Clone, Debug)]
pub struct WriteShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<WriteShareGroupStateTopicData>,
}

#[derive(Clone, Debug)]
pub struct WriteShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<WriteShareGroupStatePartitionData>,
}

#[derive(Clone, Debug)]
pub struct WriteShareGroupStatePartitionData {
    pub partition: i32,
    pub state_epoch: i32,
    pub leader_epoch: i32,
    pub start_offset: i64,
    pub delivery_complete_count: i32,
    pub state_batches: Vec<StateBatch>,
}

#[derive(Clone, Debug)]
pub struct WriteShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<WriteShareGroupStateResult>,
}

#[derive(Clone, Debug)]
pub struct WriteShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

#[derive(Clone, Debug)]
pub struct DeleteShareGroupStateRequest {
    pub group_id: String,
    pub topics: Vec<DeleteShareGroupStateTopicData>,
}

#[derive(Clone, Debug)]
pub struct DeleteShareGroupStateTopicData {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct DeleteShareGroupStateResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DeleteShareGroupStateResult>,
}

#[derive(Clone, Debug)]
pub struct DeleteShareGroupStateResult {
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}
