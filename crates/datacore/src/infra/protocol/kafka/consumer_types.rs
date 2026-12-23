// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct JoinGroupRequest {
    pub group_id: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub protocol_type: String,
    pub protocols: Vec<JoinGroupRequestProtocol>,
}

#[derive(Clone, Debug)]
pub struct JoinGroupRequestProtocol {
    pub name: String,
    pub metadata: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct JoinGroupResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub generation_id: i32,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub leader: String,
    pub skip_assignment: bool,
    pub member_id: String,
    pub members: Vec<JoinGroupResponseMember>,
}

#[derive(Clone, Debug)]
pub struct JoinGroupResponseMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub metadata: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct SyncGroupRequest {
    pub group_id: String,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub assignments: Vec<SyncGroupRequestAssignment>,
}

#[derive(Clone, Debug)]
pub struct SyncGroupRequestAssignment {
    pub member_id: String,
    pub assignment: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct SyncGroupResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub assignment: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct HeartbeatRequest {
    pub group_id: String,
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct HeartbeatResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct LeaveGroupRequest {
    pub group_id: String,
    pub member_id: String,
    pub members: Vec<LeaveGroupMember>,
}

#[derive(Clone, Debug)]
pub struct LeaveGroupMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub reason: Option<String>,
}

#[derive(Clone, Debug)]
pub struct LeaveGroupResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub members: Vec<LeaveGroupResponseMember>,
}

#[derive(Clone, Debug)]
pub struct LeaveGroupResponseMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub error_code: i16,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupHeartbeatRequest {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topic_names: Vec<String>,
    pub server_assignor: Option<String>,
    pub topic_partitions: Vec<ConsumerGroupHeartbeatTopicPartition>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupHeartbeatTopicPartition {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupHeartbeatResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub member_id: Option<String>,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub assignment: Option<ConsumerGroupHeartbeatAssignment>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupHeartbeatAssignment {
    pub topic_partitions: Vec<ConsumerGroupHeartbeatResponseTopicPartition>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupHeartbeatResponseTopicPartition {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeRequest {
    pub group_ids: Vec<String>,
    pub include_authorized_operations: bool,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeResponse {
    pub throttle_time_ms: i32,
    pub groups: Vec<ConsumerGroupDescribeResponseGroup>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeResponseGroup {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub group_id: String,
    pub group_state: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub assignor_name: String,
    pub members: Vec<ConsumerGroupDescribeResponseMember>,
    pub authorized_operations: i32,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeResponseMember {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub member_epoch: i32,
    pub client_id: String,
    pub client_host: String,
    pub subscribed_topic_ids: Vec<Vec<u8>>,
    pub assignment: Option<ConsumerGroupDescribeResponseMemberAssignment>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeResponseMemberAssignment {
    pub topic_partitions: Vec<ConsumerGroupDescribeTopicPartition>,
}

#[derive(Clone, Debug)]
pub struct ConsumerGroupDescribeTopicPartition {
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}
