// DataCore Rust implementation.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberState {
    unsubscribed,
    subscribing,
    stable,
    reconciling,
    assigning,
    unsubscribing,
    fenced,
}

#[derive(Clone, Debug)]
pub struct KIP848Member {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub subscribed_topic_names: Vec<String>,
    pub subscribed_topic_regex: Option<String>,
    pub server_assignor: Option<String>,
    pub member_epoch: i32,
    pub previous_member_epoch: i32,
    pub state: MemberState,
    pub assigned_partitions: Vec<TopicPartition>,
    pub pending_partitions: Vec<TopicPartition>,
    pub revoking_partitions: Vec<TopicPartition>,
    pub rebalance_timeout_ms: i32,
    pub session_timeout_ms: i32,
    pub last_heartbeat: i64,
    pub joined_at: i64,
}

#[derive(Clone, Debug)]
pub struct TopicPartition {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partition: i32,
}

#[derive(Clone, Debug)]
pub struct KIP848ConsumerGroup {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub state: KIP848GroupState,
    pub protocol_type: String,
    pub server_assignor: String,
    pub members: std::collections::HashMap<String, Box<KIP848Member>>,
    pub target_assignment: std::collections::HashMap<String, Vec<TopicPartition>>,
    pub current_assignment: std::collections::HashMap<String, Vec<TopicPartition>>,
    pub subscribed_topics: std::collections::HashMap<String, bool>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KIP848GroupState {
    empty,
    assigning,
    reconciling,
    stable,
    dead,
}

pub trait ServerAssignor {
    fn name(&mut self) -> String;
    fn assign(
        &mut self,
        members: Vec<MemberSubscription>,
        topics: std::collections::HashMap<String, TopicMetadata>,
    ) -> Result<std::collections::HashMap<String, Vec<TopicPartition>>, String>;
}

#[derive(Clone, Debug)]
pub struct MemberSubscription {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub topics: Vec<String>,
    pub owned_partitions: Vec<TopicPartition>,
}

#[derive(Clone, Debug)]
pub struct TopicMetadata {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partition_count: isize,
}
