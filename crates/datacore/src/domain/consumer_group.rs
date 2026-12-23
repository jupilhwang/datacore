// Consumer group domain model.

impl GroupState {
    pub fn str(&self) -> String {
        match self {
            GroupState::empty => "Empty",
            GroupState::preparing_rebalance => "PreparingRebalance",
            GroupState::completing_rebalance => "CompletingRebalance",
            GroupState::stable => "Stable",
            GroupState::dead => "Dead",
        }
        .to_string()
    }
}

#[derive(Clone, Debug)]
pub struct ConsumerGroup {
    pub group_id: String,
    pub generation_id: isize,
    pub protocol_type: String,
    pub protocol: String,
    pub leader: String,
    pub state: GroupState,
    pub members: Vec<GroupMember>,
    pub members_map: std::collections::HashMap<String, isize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupState {
    empty,
    preparing_rebalance,
    completing_rebalance,
    stable,
    dead,
}

#[derive(Clone, Debug)]
pub struct GroupMember {
    pub member_id: String,
    pub group_instance_id: String,
    pub client_id: String,
    pub client_host: String,
    pub metadata: Vec<u8>,
    pub assignment: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct GroupInfo {
    pub group_id: String,
    pub protocol_type: String,
    pub state: String,
}
