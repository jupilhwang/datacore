// @generated from src/domain/share_group.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ShareGroupState {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl ShareMemberState {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl RecordState {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl AcknowledgeType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl SharePartition {
    pub fn to_state(&self) -> SharePartitionState {
        todo!()
    }
}

impl SharePartitionState {
    pub fn to_partition(&self) -> SharePartition {
        todo!()
    }
}

pub struct ShareGroup {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub state: ShareGroupState,
    pub members: std::collections::HashMap<String, Box<ShareMember>>,
    pub target_assignment: std::collections::HashMap<String, Vec<SharePartitionAssignment>>,
    pub subscribed_topics: std::collections::HashMap<String, bool>,
    pub record_lock_duration_ms: i32,
    pub delivery_attempt_limit: i32,
    pub max_partition_locks: i32,
    pub heartbeat_interval_ms: i32,
    pub session_timeout_ms: i32,
    pub created_at: i64,
    pub updated_at: i64,
}

pub enum ShareGroupState {
    empty,
    stable,
    dead,
}

pub struct ShareMember {
    pub member_id: String,
    pub rack_id: String,
    pub client_id: String,
    pub client_host: String,
    pub subscribed_topic_names: Vec<String>,
    pub member_epoch: i32,
    pub state: ShareMemberState,
    pub assigned_partitions: Vec<SharePartitionAssignment>,
    pub last_heartbeat: i64,
    pub joined_at: i64,
}

pub enum ShareMemberState {
    joining,
    stable,
    leaving,
    fenced,
}

pub struct SharePartitionAssignment {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partitions: Vec<i32>,
}

pub struct SharePartition {
    pub topic_name: String,
    pub partition: i32,
    pub group_id: String,
    pub start_offset: i64,
    pub end_offset: i64,
    pub record_states: std::collections::HashMap<i64, RecordState>,
    pub acquired_records: std::collections::HashMap<i64, AcquiredRecord>,
    pub delivery_counts: std::collections::HashMap<i64, i32>,
    pub total_acquired: i64,
    pub total_acknowledged: i64,
    pub total_released: i64,
    pub total_rejected: i64,
}

pub enum RecordState {
    available,
    acquired,
    acknowledged,
    archived,
}

pub struct AcquiredRecord {
    pub offset: i64,
    pub member_id: String,
    pub delivery_count: i32,
    pub acquired_at: i64,
    pub lock_expires_at: i64,
}

pub struct ShareSession {
    pub group_id: String,
    pub member_id: String,
    pub session_epoch: i32,
    pub partitions: Vec<ShareSessionPartition>,
    pub acquired_locks: std::collections::HashMap<String, Vec<i64>>,
    pub created_at: i64,
    pub last_used: i64,
}

pub struct ShareSessionPartition {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partition: i32,
}

pub enum AcknowledgeType {
    accept,
    release,
    reject,
}

pub struct AcknowledgementBatch {
    pub topic_name: String,
    pub partition: i32,
    pub first_offset: i64,
    pub last_offset: i64,
    pub acknowledge_type: AcknowledgeType,
    pub gap_offsets: Vec<i64>,
}

pub struct ShareFetchResult {
    pub topic_name: String,
    pub partition: i32,
    pub records: Vec<crate::domain::Record>,
    pub acquired_records: Vec<AcquiredRecordInfo>,
    pub error_code: i16,
    pub error_message: String,
    pub acquired_offset: i64,
    pub last_fetched_offset: i64,
}

pub struct AcquiredRecordInfo {
    pub offset: i64,
    pub delivery_count: i32,
    pub timestamp: i64,
}

pub struct ShareAcknowledgeResult {
    pub topic_name: String,
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

pub struct ShareGroupConfig {
    pub record_lock_duration_ms: i32,
    pub delivery_attempt_limit: i32,
    pub max_partition_locks: i32,
    pub heartbeat_interval_ms: i32,
    pub session_timeout_ms: i32,
    pub max_share_sessions: i32,
}

pub fn new_share_group(group_id: String, config: ShareGroupConfig) -> ShareGroup {
    todo!()
}

pub fn new_share_partition(
    topic_name: String,
    partition: i32,
    group_id: String,
    start_offset: i64,
) -> SharePartition {
    todo!()
}

pub fn acknowledge_type_from_value(value: u8) -> Result<AcknowledgeType, String> {
    todo!()
}

pub fn is_share_group_type(group_type: String) -> bool {
    todo!()
}

pub fn record_state_to_u8(s: RecordState) -> u8 {
    todo!()
}

pub fn record_state_from_u8(v: u8) -> RecordState {
    todo!()
}

pub struct SharePartitionState {
    pub group_id: String,
    pub topic_name: String,
    pub partition: i32,
    pub start_offset: i64,
    pub end_offset: i64,
    pub record_states: std::collections::HashMap<i64, u8>,
    pub acquired_records: std::collections::HashMap<i64, AcquiredRecordState>,
    pub delivery_counts: std::collections::HashMap<i64, i32>,
    pub total_acquired: i64,
    pub total_acknowledged: i64,
    pub total_released: i64,
    pub total_rejected: i64,
}

pub struct AcquiredRecordState {
    pub offset: i64,
    pub member_id: String,
    pub delivery_count: i32,
    pub acquired_at: i64,
    pub lock_expires_at: i64,
}
