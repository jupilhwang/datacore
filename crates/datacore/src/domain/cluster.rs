// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct PartitionAssignment {
    pub topic_name: String,
    pub topic_id: Vec<u8>,
    pub partition: i32,
    pub preferred_broker: i32,
    pub replica_brokers: Vec<i32>,
    pub isr_brokers: Vec<i32>,
    pub partition_epoch: i32,
    pub assigned_at: i64,
    pub reassigned_at: i64,
}

#[derive(Clone, Debug)]
pub struct PartitionAssignmentSnapshot {
    pub cluster_id: String,
    pub version: i64,
    pub assignments: Vec<PartitionAssignment>,
    pub created_at: i64,
    pub created_by: i32,
}

#[derive(Clone, Debug)]
pub struct PartitionAssignerConfig {
    pub strategy: AssignmentStrategy,
    pub rack_aware: bool,
    pub sticky_assign: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssignmentStrategy {
    round_robin,
    range,
    sticky,
}

#[derive(Clone, Debug)]
pub struct BrokerInfo {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
    pub security_protocol: String,
    pub endpoints: Vec<BrokerEndpoint>,
    pub status: BrokerStatus,
    pub registered_at: i64,
    pub last_heartbeat: i64,
    pub version: String,
    pub features: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct BrokerEndpoint {
    pub name: String,
    pub host: String,
    pub port: i32,
    pub security_protocol: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrokerStatus {
    starting,
    active,
    draining,
    shutdown,
    dead,
}

#[derive(Clone, Debug)]
pub struct BrokerHeartbeat {
    pub broker_id: i32,
    pub timestamp: i64,
    pub current_load: BrokerLoad,
    pub wants_shutdown: bool,
}

#[derive(Clone, Debug)]
pub struct BrokerLoad {
    pub connections: isize,
    pub requests_per_sec: f64,
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
    pub cpu_percent: f64,
    pub memory_percent: f64,
}

#[derive(Clone, Debug)]
pub struct ClusterMetadata {
    pub cluster_id: String,
    pub controller_id: i32,
    pub brokers: Vec<BrokerInfo>,
    pub metadata_version: i64,
    pub updated_at: i64,
}

pub fn new_cluster_metadata(cluster_id: String) -> ClusterMetadata {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    ClusterMetadata {
        cluster_id,
        controller_id: -1,
        brokers: Vec::new(),
        metadata_version: 0,
        updated_at: now,
    }
}

#[derive(Clone, Debug)]
pub struct StorageCapability {
    pub name: String,
    pub supports_multi_broker: bool,
    pub supports_transactions: bool,
    pub supports_compaction: bool,
    pub is_persistent: bool,
    pub is_distributed: bool,
}

pub const memory_storage_capability: &'static str = "";

pub const s3_storage_capability: &'static str = "";

pub const postgresql_storage_capability: &'static str = "";

#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub cluster_id: String,
    pub broker_heartbeat_interval_ms: i32,
    pub broker_session_timeout_ms: i32,
    pub metadata_refresh_interval_ms: i32,
    pub multi_broker_enabled: bool,
}

#[derive(Clone, Debug)]
pub struct ClusterEvent {
    pub event_type: ClusterEventType,
    pub broker_id: i32,
    pub timestamp: i64,
    pub details: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterEventType {
    broker_joined,
    broker_left,
    broker_failed,
    metadata_updated,
    partition_reassigned,
}
