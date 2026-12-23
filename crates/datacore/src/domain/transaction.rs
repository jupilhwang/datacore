// Transaction domain models.

impl TransactionState {
    pub fn str(&self) -> String {
        match self {
            TransactionState::empty => "Empty",
            TransactionState::ongoing => "Ongoing",
            TransactionState::prepare_commit => "PrepareCommit",
            TransactionState::prepare_abort => "PrepareAbort",
            TransactionState::complete_commit => "CompleteCommit",
            TransactionState::complete_abort => "CompleteAbort",
            TransactionState::dead => "Dead",
            TransactionState::prepare_epoch_fence => "PrepareEpochFence",
        }
        .to_string()
    }
}

impl TransactionResult {
    pub fn boolean(&self) -> bool {
        matches!(self, TransactionResult::commit)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionResult {
    commit = 0,
    abort = 1,
}

#[derive(Clone, Debug)]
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
    match s.as_str() {
        "Empty" => TransactionState::empty,
        "Ongoing" => TransactionState::ongoing,
        "PrepareCommit" => TransactionState::prepare_commit,
        "PrepareAbort" => TransactionState::prepare_abort,
        "CompleteCommit" => TransactionState::complete_commit,
        "CompleteAbort" => TransactionState::complete_abort,
        "Dead" => TransactionState::dead,
        "PrepareEpochFence" => TransactionState::prepare_epoch_fence,
        _ => TransactionState::empty,
    }
}

#[derive(Clone, Debug)]
pub struct InitProducerIdResult {
    pub producer_id: i64,
    pub producer_epoch: i16,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarker {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub transaction_result: TransactionResult,
    pub topics: Vec<WriteTxnMarkerTopic>,
}

#[derive(Clone, Debug)]
pub struct WriteTxnMarkerTopic {
    pub name: String,
    pub partitions: Vec<isize>,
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
    pub partition: isize,
    pub error_code: i16,
}
