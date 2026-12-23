// Classic consumer group coordinator.

use crate::domain::{ConsumerGroup, GroupInfo, GroupMember, GroupState};
use std::sync::atomic::{AtomicU64, Ordering};

static GROUP_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn code(c: crate::domain::ErrorCode) -> i16 {
    c as i16
}

impl GroupCoordinator {
    pub fn join_group(&mut self, req: JoinGroupRequest) -> JoinGroupResponse {
        let mut group = match self.storage.load_group(req.group_id.clone()) {
            Ok(g) => g,
            Err(_) => ConsumerGroup {
                group_id: req.group_id.clone(),
                generation_id: 0,
                protocol_type: req.protocol_type.clone(),
                protocol: String::new(),
                leader: String::new(),
                state: GroupState::empty,
                members: Vec::new(),
                members_map: std::collections::HashMap::new(),
            },
        };
        let member_id = if req.member_id.is_empty() {
            generate_id()
        } else {
            req.member_id.clone()
        };
        let selected =
            if let Some(existing) = group.members.iter().find(|m| m.member_id == member_id) {
                req.protocols
                    .iter()
                    .find(|p| p.name == group.protocol)
                    .cloned()
                    .unwrap_or_else(|| {
                        req.protocols.first().cloned().unwrap_or(Protocol {
                            name: existing.member_id.clone(),
                            metadata: existing.metadata.clone(),
                        })
                    })
            } else {
                match req.protocols.first() {
                    Some(p) => p.clone(),
                    None => Protocol {
                        name: String::new(),
                        metadata: Vec::new(),
                    },
                }
            };
        let protocol_name = if !group.protocol.is_empty()
            && req.protocols.iter().any(|p| p.name == group.protocol)
        {
            group.protocol.clone()
        } else {
            selected.name.clone()
        };
        group.protocol_type = if req.protocol_type.is_empty() {
            group.protocol_type.clone()
        } else {
            req.protocol_type.clone()
        };
        group.protocol = protocol_name.clone();
        if let Some(m) = group.members.iter_mut().find(|m| m.member_id == member_id) {
            m.group_instance_id = req.group_instance_id.clone();
            m.metadata = selected.metadata.clone();
        } else {
            group.members.push(GroupMember {
                member_id: member_id.clone(),
                group_instance_id: req.group_instance_id.clone(),
                client_id: String::new(),
                client_host: String::new(),
                metadata: selected.metadata.clone(),
                assignment: Vec::new(),
            });
        }
        group.generation_id += 1;
        if group.leader.is_empty() || !group.members.iter().any(|m| m.member_id == group.leader) {
            group.leader = group.members[0].member_id.clone();
        }
        group.state = GroupState::completing_rebalance;
        group.members_map = group
            .members
            .iter()
            .enumerate()
            .map(|(i, m)| (m.member_id.clone(), i as isize))
            .collect();
        let _ = self.storage.save_group(group.clone());
        JoinGroupResponse {
            error_code: code(crate::domain::ErrorCode::none),
            generation_id: group.generation_id,
            protocol_type: group.protocol_type,
            protocol_name: group.protocol,
            leader: group.leader,
            member_id,
            members: group.members,
        }
    }

    pub fn sync_group(&mut self, req: SyncGroupRequest) -> SyncGroupResponse {
        let mut group = match self.storage.load_group(req.group_id.clone()) {
            Ok(g) => g,
            Err(_) => {
                return SyncGroupResponse {
                    error_code: code(crate::domain::ErrorCode::group_id_not_found),
                    assignment: Vec::new(),
                }
            }
        };
        if req.generation_id != group.generation_id {
            return SyncGroupResponse {
                error_code: code(crate::domain::ErrorCode::illegal_generation),
                assignment: Vec::new(),
            };
        }
        if !group.members.iter().any(|m| m.member_id == req.member_id) {
            return SyncGroupResponse {
                error_code: code(crate::domain::ErrorCode::unknown_member_id),
                assignment: Vec::new(),
            };
        }
        if !req.assignments.is_empty() {
            for a in &req.assignments {
                if let Some(m) = group
                    .members
                    .iter_mut()
                    .find(|m| m.member_id == a.member_id)
                {
                    m.assignment = a.assignment.clone();
                }
            }
        }
        let assignment = group
            .members
            .iter()
            .find(|m| m.member_id == req.member_id)
            .map(|m| m.assignment.clone())
            .unwrap_or_default();
        group.state = GroupState::stable;
        let _ = self.storage.save_group(group);
        SyncGroupResponse {
            error_code: code(crate::domain::ErrorCode::none),
            assignment,
        }
    }

    pub fn heartbeat(&mut self, req: HeartbeatRequest) -> HeartbeatResponse {
        let group = match self.storage.load_group(req.group_id) {
            Ok(g) => g,
            Err(_) => {
                return HeartbeatResponse {
                    error_code: code(crate::domain::ErrorCode::group_id_not_found),
                }
            }
        };
        if req.generation_id != group.generation_id {
            return HeartbeatResponse {
                error_code: code(crate::domain::ErrorCode::illegal_generation),
            };
        }
        if !group.members.iter().any(|m| m.member_id == req.member_id) {
            return HeartbeatResponse {
                error_code: code(crate::domain::ErrorCode::unknown_member_id),
            };
        }
        HeartbeatResponse {
            error_code: code(crate::domain::ErrorCode::none),
        }
    }

    pub fn leave_group(&mut self, group_id: String, member_id: String) -> i16 {
        let mut group = match self.storage.load_group(group_id.clone()) {
            Ok(g) => g,
            Err(_) => return code(crate::domain::ErrorCode::group_id_not_found),
        };
        let before = group.members.len();
        group.members.retain(|m| m.member_id != member_id);
        if group.members.len() == before {
            return code(crate::domain::ErrorCode::unknown_member_id);
        }
        group.generation_id += 1;
        group.members_map = group
            .members
            .iter()
            .enumerate()
            .map(|(i, m)| (m.member_id.clone(), i as isize))
            .collect();
        if group.members.is_empty() {
            group.state = GroupState::empty;
            group.leader.clear();
        } else if group.leader == member_id {
            group.leader = group.members[0].member_id.clone();
        }
        let _ = self.storage.save_group(group);
        code(crate::domain::ErrorCode::none)
    }

    pub fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        let mut groups = self.storage.list_groups()?;
        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(groups)
    }

    pub fn describe_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        self.storage.load_group(group_id)
    }
}

pub struct GroupCoordinator {
    pub storage: Box<dyn crate::service::port::GroupStoragePort>,
}

pub fn new_group_coordinator(
    storage: Box<dyn crate::service::port::GroupStoragePort>,
) -> Box<GroupCoordinator> {
    Box::new(GroupCoordinator { storage })
}

#[derive(Clone, Debug)]
pub struct JoinGroupRequest {
    pub group_id: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub member_id: String,
    pub group_instance_id: String,
    pub protocol_type: String,
    pub protocols: Vec<Protocol>,
}

#[derive(Clone, Debug)]
pub struct Protocol {
    pub name: String,
    pub metadata: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct JoinGroupResponse {
    pub error_code: i16,
    pub generation_id: isize,
    pub protocol_type: String,
    pub protocol_name: String,
    pub leader: String,
    pub member_id: String,
    pub members: Vec<GroupMember>,
}

#[derive(Clone, Debug)]
pub struct SyncGroupRequest {
    pub group_id: String,
    pub generation_id: isize,
    pub member_id: String,
    pub assignments: Vec<MemberAssignment>,
}

#[derive(Clone, Debug)]
pub struct MemberAssignment {
    pub member_id: String,
    pub assignment: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct SyncGroupResponse {
    pub error_code: i16,
    pub assignment: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct HeartbeatRequest {
    pub group_id: String,
    pub generation_id: isize,
    pub member_id: String,
}

#[derive(Clone, Debug)]
pub struct HeartbeatResponse {
    pub error_code: i16,
}

pub fn generate_id() -> String {
    let c = GROUP_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("member-{}-{}", now_ms(), c)
}
