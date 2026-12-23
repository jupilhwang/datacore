// DataCore Rust implementation.

impl ShareGroupState {
    pub fn str(&self) -> String {
        match self {
            ShareGroupState::empty => "EMPTY",
            ShareGroupState::stable => "STABLE",
            ShareGroupState::dead => "DEAD",
        }
        .to_string()
    }
}

impl ShareMemberState {
    pub fn str(&self) -> String {
        match self {
            ShareMemberState::joining => "JOINING",
            ShareMemberState::stable => "STABLE",
            ShareMemberState::leaving => "LEAVING",
            ShareMemberState::fenced => "FENCED",
        }
        .to_string()
    }
}

impl RecordState {
    pub fn str(&self) -> String {
        match self {
            RecordState::available => "AVAILABLE",
            RecordState::acquired => "ACQUIRED",
            RecordState::acknowledged => "ACKNOWLEDGED",
            RecordState::archived => "ARCHIVED",
        }
        .to_string()
    }
}

impl AcknowledgeType {
    pub fn str(&self) -> String {
        match self {
            AcknowledgeType::accept => "ACCEPT",
            AcknowledgeType::release => "RELEASE",
            AcknowledgeType::reject => "REJECT",
        }
        .to_string()
    }
}

impl SharePartition {
    pub fn to_state(&self) -> SharePartitionState {
        let mut rs = std::collections::HashMap::new();
        for (offset, state) in &self.record_states {
            rs.insert(*offset, record_state_to_u8_val(state));
        }
        let mut ar = std::collections::HashMap::new();
        for (offset, acquired) in &self.acquired_records {
            ar.insert(
                *offset,
                AcquiredRecordState {
                    offset: acquired.offset,
                    member_id: acquired.member_id.clone(),
                    delivery_count: acquired.delivery_count,
                    acquired_at: acquired.acquired_at,
                    lock_expires_at: acquired.lock_expires_at,
                },
            );
        }
        SharePartitionState {
            group_id: self.group_id.clone(),
            topic_name: self.topic_name.clone(),
            partition: self.partition,
            start_offset: self.start_offset,
            end_offset: self.end_offset,
            record_states: rs,
            acquired_records: ar,
            delivery_counts: self.delivery_counts.clone(),
            total_acquired: self.total_acquired,
            total_acknowledged: self.total_acknowledged,
            total_released: self.total_released,
            total_rejected: self.total_rejected,
        }
    }
}

impl SharePartitionState {
    pub fn to_partition(&self) -> SharePartition {
        let mut rs = std::collections::HashMap::new();
        for (offset, state_val) in &self.record_states {
            rs.insert(*offset, record_state_from_u8_val(*state_val));
        }
        let mut ar = std::collections::HashMap::new();
        for (offset, acquired) in &self.acquired_records {
            ar.insert(
                *offset,
                AcquiredRecord {
                    offset: acquired.offset,
                    member_id: acquired.member_id.clone(),
                    delivery_count: acquired.delivery_count,
                    acquired_at: acquired.acquired_at,
                    lock_expires_at: acquired.lock_expires_at,
                },
            );
        }
        SharePartition {
            group_id: self.group_id.clone(),
            topic_name: self.topic_name.clone(),
            partition: self.partition,
            start_offset: self.start_offset,
            end_offset: self.end_offset,
            record_states: rs,
            acquired_records: ar,
            delivery_counts: self.delivery_counts.clone(),
            total_acquired: self.total_acquired,
            total_acknowledged: self.total_acknowledged,
            total_released: self.total_released,
            total_rejected: self.total_rejected,
        }
    }
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShareGroupState {
    empty,
    stable,
    dead,
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShareMemberState {
    joining,
    stable,
    leaving,
    fenced,
}

#[derive(Clone, Debug)]
pub struct SharePartitionAssignment {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordState {
    available,
    acquired,
    acknowledged,
    archived,
}

#[derive(Clone, Debug)]
pub struct AcquiredRecord {
    pub offset: i64,
    pub member_id: String,
    pub delivery_count: i32,
    pub acquired_at: i64,
    pub lock_expires_at: i64,
}

#[derive(Clone, Debug)]
pub struct ShareSession {
    pub group_id: String,
    pub member_id: String,
    pub session_epoch: i32,
    pub partitions: Vec<ShareSessionPartition>,
    pub acquired_locks: std::collections::HashMap<String, Vec<i64>>,
    pub created_at: i64,
    pub last_used: i64,
}

#[derive(Clone, Debug)]
pub struct ShareSessionPartition {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partition: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcknowledgeType {
    accept,
    release,
    reject,
}

#[derive(Clone, Debug)]
pub struct AcknowledgementBatch {
    pub topic_name: String,
    pub partition: i32,
    pub first_offset: i64,
    pub last_offset: i64,
    pub acknowledge_type: AcknowledgeType,
    pub gap_offsets: Vec<i64>,
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub struct AcquiredRecordInfo {
    pub offset: i64,
    pub delivery_count: i32,
    pub timestamp: i64,
}

#[derive(Clone, Debug)]
pub struct ShareAcknowledgeResult {
    pub topic_name: String,
    pub partition: i32,
    pub error_code: i16,
    pub error_message: String,
}

#[derive(Clone, Debug)]
pub struct ShareGroupConfig {
    pub record_lock_duration_ms: i32,
    pub delivery_attempt_limit: i32,
    pub max_partition_locks: i32,
    pub heartbeat_interval_ms: i32,
    pub session_timeout_ms: i32,
    pub max_share_sessions: i32,
}

pub fn new_share_group(group_id: String, config: ShareGroupConfig) -> ShareGroup {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    ShareGroup {
        group_id,
        group_epoch: 0,
        assignment_epoch: 0,
        state: ShareGroupState::empty,
        members: std::collections::HashMap::new(),
        target_assignment: std::collections::HashMap::new(),
        subscribed_topics: std::collections::HashMap::new(),
        record_lock_duration_ms: config.record_lock_duration_ms,
        delivery_attempt_limit: config.delivery_attempt_limit,
        max_partition_locks: config.max_partition_locks,
        heartbeat_interval_ms: config.heartbeat_interval_ms,
        session_timeout_ms: config.session_timeout_ms,
        created_at: now,
        updated_at: now,
    }
}

pub fn new_share_partition(
    topic_name: String,
    partition: i32,
    group_id: String,
    start_offset: i64,
) -> SharePartition {
    SharePartition {
        topic_name,
        partition,
        group_id,
        start_offset,
        end_offset: start_offset,
        record_states: std::collections::HashMap::new(),
        acquired_records: std::collections::HashMap::new(),
        delivery_counts: std::collections::HashMap::new(),
        total_acquired: 0,
        total_acknowledged: 0,
        total_released: 0,
        total_rejected: 0,
    }
}

pub fn acknowledge_type_from_value(value: u8) -> Result<AcknowledgeType, String> {
    match value {
        1 => Ok(AcknowledgeType::accept),
        2 => Ok(AcknowledgeType::release),
        3 => Ok(AcknowledgeType::reject),
        _ => Err(format!("unknown acknowledge type: {}", value)),
    }
}

pub fn is_share_group_type(group_type: String) -> bool {
    group_type == "share"
}

pub fn record_state_to_u8(s: RecordState) -> u8 {
    match s {
        RecordState::available => 0,
        RecordState::acquired => 1,
        RecordState::acknowledged => 2,
        RecordState::archived => 3,
    }
}

pub fn record_state_from_u8(v: u8) -> RecordState {
    match v {
        0 => RecordState::available,
        1 => RecordState::acquired,
        2 => RecordState::acknowledged,
        3 => RecordState::archived,
        _ => RecordState::available,
    }
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub struct AcquiredRecordState {
    pub offset: i64,
    pub member_id: String,
    pub delivery_count: i32,
    pub acquired_at: i64,
    pub lock_expires_at: i64,
}

fn record_state_to_u8_val(s: &RecordState) -> u8 {
    match s {
        RecordState::available => 0,
        RecordState::acquired => 1,
        RecordState::acknowledged => 2,
        RecordState::archived => 3,
    }
}

fn record_state_from_u8_val(v: u8) -> RecordState {
    match v {
        0 => RecordState::available,
        1 => RecordState::acquired,
        2 => RecordState::acknowledged,
        3 => RecordState::archived,
        _ => RecordState::available,
    }
}
