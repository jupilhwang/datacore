// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct InitProducerIdRequest {
    pub transactional_id: Option<String>,
    pub transaction_timeout_ms: i32,
    pub producer_id: i64,
    pub producer_epoch: i16,
}

#[derive(Clone, Debug)]
pub struct InitProducerIdResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub producer_id: i64,
    pub producer_epoch: i16,
}

#[derive(Clone, Debug)]
pub struct AddPartitionsToTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub topics: Vec<AddPartitionsToTxnTopic>,
}

#[derive(Clone, Debug)]
pub struct AddPartitionsToTxnTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct AddPartitionsToTxnResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<AddPartitionsToTxnResult>,
}

#[derive(Clone, Debug)]
pub struct AddPartitionsToTxnResult {
    pub name: String,
    pub partitions: Vec<AddPartitionsToTxnPartitionResult>,
}

#[derive(Clone, Debug)]
pub struct AddPartitionsToTxnPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct AddOffsetsToTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub group_id: String,
}

#[derive(Clone, Debug)]
pub struct AddOffsetsToTxnResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct EndTxnRequest {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub transaction_result: bool,
}

#[derive(Clone, Debug)]
pub struct EndTxnResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitRequest {
    pub transactional_id: String,
    pub group_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub topics: Vec<TxnOffsetCommitRequestTopic>,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitRequestTopic {
    pub name: String,
    pub partitions: Vec<TxnOffsetCommitRequestPartition>,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitRequestPartition {
    pub partition_index: i32,
    pub committed_offset: i64,
    pub committed_leader_epoch: i32,
    pub committed_metadata: String,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<TxnOffsetCommitResponseTopic>,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitResponseTopic {
    pub name: String,
    pub partitions: Vec<TxnOffsetCommitResponsePartition>,
}

#[derive(Clone, Debug)]
pub struct TxnOffsetCommitResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkersRequest {
    pub markers: Vec<WriteTxnMarker>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarker {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub transaction_result: bool,
    pub topics: Vec<WriteTxnMarkerTopic>,
    pub coordinator_epoch: i32,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkerTopic {
    pub name: String,
    pub partition_indexes: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkersResponse {
    pub markers: Vec<WriteTxnMarkerResult>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkerResult {
    pub producer_id: i64,
    pub topics: Vec<WriteTxnMarkerTopicResult>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkerTopicResult {
    pub name: String,
    pub partitions: Vec<WriteTxnMarkerPartitionResult>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkerPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
}
