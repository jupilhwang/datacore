// @generated from src/domain/transaction.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl TransactionState {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl TransactionResult {
    pub fn boolean(&self) -> bool {
        todo!()
    }
}

pub enum TransactionState {
    empty = 0,
    ongoing = 1,
    prepare_commit = 2,
    prepare_abort = 3,
    complete_commit = 4,
    complete_abort = 5,
    dead = 6,
    prepare_epoch_fence = 7,
}

pub enum TransactionResult {
    commit = 0,
    abort = 1,
}

pub struct TransactionMetadata {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub txn_timeout_ms: i32,
    pub state: TransactionState,
    pub topic_partitions: Vec<crate::domain::TopicPartition>,
    pub txn_start_timestamp: i64,
    pub txn_last_update_timestamp: i64,
}

pub fn transaction_state_from_string(s: String) -> TransactionState {
    todo!()
}

pub struct InitProducerIdResult {
    pub producer_id: i64,
    pub producer_epoch: i16,
}

pub struct WriteTxnMarker {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub transaction_result: TransactionResult,
    pub topics: Vec<WriteTxnMarkerTopic>,
}

pub struct WriteTxnMarkerTopic {
    pub name: String,
    pub partitions: Vec<isize>,
}

pub struct WriteTxnMarkerResult {
    pub producer_id: i64,
    pub topics: Vec<WriteTxnMarkerTopicResult>,
}

pub struct WriteTxnMarkerTopicResult {
    pub name: String,
    pub partitions: Vec<WriteTxnMarkerPartitionResult>,
}

pub struct WriteTxnMarkerPartitionResult {
    pub partition: isize,
    pub error_code: i16,
}
