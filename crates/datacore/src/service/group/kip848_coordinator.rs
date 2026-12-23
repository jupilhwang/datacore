// KIP-848 consumer group coordinator (server-side assignment).

use crate::service::group::{
    KIP848ConsumerGroup, KIP848GroupState, KIP848Member, MemberState, MemberSubscription,
    ServerAssignor, TopicMetadata, TopicPartition,
};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn err_code(code: crate::domain::ErrorCode) -> i16 {
    code as i16
}

fn empty_heartbeat_result(
    member_id: String,
    member_epoch: i32,
    heartbeat_interval_ms: i32,
    code: crate::domain::ErrorCode,
    message: &str,
) -> HeartbeatResult {
    HeartbeatResult {
        error_code: err_code(code),
        error_message: if message.is_empty() {
            None
        } else {
            Some(message.to_string())
        },
        member_id,
        member_epoch,
        heartbeat_interval_ms,
        assignment: None,
    }
}

impl KIP848GroupCoordinator {
    pub fn process_heartbeat(
        &mut self,
        group_id: String,
        member_id: String,
        member_epoch: i32,
        instance_id: Option<String>,
        rack_id: Option<String>,
        rebalance_timeout_ms: i32,
        subscribed_topic_names: Vec<String>,
        server_assignor: Option<String>,
    ) -> Result<HeartbeatResult, String> {
        if group_id.is_empty() {
            return Ok(empty_heartbeat_result(
                member_id,
                member_epoch,
                self.heartbeat_interval_ms,
                crate::domain::ErrorCode::invalid_group_id,
                "group id is required",
            ));
        }
        let group = self.get_or_create_group(group_id.clone());
        let now = now_ms();
        if member_id.is_empty() || !group.members.contains_key(&member_id) {
            return self.handle_join(
                *group,
                instance_id,
                rack_id,
                rebalance_timeout_ms,
                subscribed_topic_names,
                server_assignor,
                now,
            );
        }
        self.handle_heartbeat(*group, member_id, member_epoch, subscribed_topic_names, now)
    }

    pub fn get_or_create_group(&mut self, group_id: String) -> Box<KIP848ConsumerGroup> {
        if !self.groups.contains_key(&group_id) {
            let now = now_ms();
            let group = KIP848ConsumerGroup {
                group_id: group_id.clone(),
                group_epoch: 0,
                assignment_epoch: 0,
                state: KIP848GroupState::empty,
                protocol_type: "consumer".to_string(),
                server_assignor: self.default_assignor.clone(),
                members: HashMap::new(),
                target_assignment: HashMap::new(),
                current_assignment: HashMap::new(),
                subscribed_topics: HashMap::new(),
                created_at: now,
                updated_at: now,
            };
            self.groups.insert(group_id.clone(), Box::new(group));
        }
        self.groups.get(&group_id).cloned().unwrap_or_else(|| {
            Box::new(KIP848ConsumerGroup {
                group_id,
                group_epoch: 0,
                assignment_epoch: 0,
                state: KIP848GroupState::empty,
                protocol_type: "consumer".to_string(),
                server_assignor: self.default_assignor.clone(),
                members: HashMap::new(),
                target_assignment: HashMap::new(),
                current_assignment: HashMap::new(),
                subscribed_topics: HashMap::new(),
                created_at: now_ms(),
                updated_at: now_ms(),
            })
        })
    }

    pub fn handle_join(
        &mut self,
        mut group: KIP848ConsumerGroup,
        instance_id: Option<String>,
        rack_id: Option<String>,
        rebalance_timeout_ms: i32,
        subscribed_topic_names: Vec<String>,
        server_assignor: Option<String>,
        now: i64,
    ) -> Result<HeartbeatResult, String> {
        let member_id = crate::service::group::share_coordinator::generate_member_id();
        let epoch = 1;
        let member = KIP848Member {
            member_id: member_id.clone(),
            instance_id,
            rack_id,
            client_id: String::new(),
            client_host: String::new(),
            subscribed_topic_names: subscribed_topic_names.clone(),
            subscribed_topic_regex: None,
            server_assignor: server_assignor.clone(),
            member_epoch: epoch,
            previous_member_epoch: 0,
            state: MemberState::stable,
            assigned_partitions: Vec::new(),
            pending_partitions: Vec::new(),
            revoking_partitions: Vec::new(),
            rebalance_timeout_ms: if rebalance_timeout_ms > 0 {
                rebalance_timeout_ms
            } else {
                self.rebalance_timeout_ms
            },
            session_timeout_ms: self.session_timeout_ms,
            last_heartbeat: now,
            joined_at: now,
        };
        group.members.insert(member_id.clone(), Box::new(member));
        if let Some(a) = server_assignor {
            group.server_assignor = a;
        }
        for t in &subscribed_topic_names {
            group.subscribed_topics.insert(t.clone(), true);
        }
        group.group_epoch += 1;
        group.updated_at = now;
        group.state = KIP848GroupState::assigning;
        let group_id = group.group_id.clone();
        self.groups.insert(group_id.clone(), Box::new(group));
        self.compute_assignment_for(&group_id)?;
        let assignment = self.groups.get(&group_id).and_then(|g| {
            g.members
                .get(&member_id)
                .map(|m| m.assigned_partitions.clone())
        });
        Ok(HeartbeatResult {
            error_code: err_code(crate::domain::ErrorCode::none),
            error_message: None,
            member_id,
            member_epoch: epoch,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            assignment,
        })
    }

    fn compute_assignment_for(&mut self, group_id: &str) -> Result<(), String> {
        let Some(g) = self.groups.get(group_id).cloned() else {
            return Ok(());
        };
        self.compute_assignment(*g)
    }

    pub fn handle_leave(
        &mut self,
        mut group: KIP848ConsumerGroup,
        member_id: String,
        now: i64,
    ) -> Result<HeartbeatResult, String> {
        let Some(removed) = group.members.remove(&member_id) else {
            return Ok(empty_heartbeat_result(
                member_id,
                0,
                self.heartbeat_interval_ms,
                crate::domain::ErrorCode::unknown_member_id,
                "unknown member",
            ));
        };
        group.group_epoch += 1;
        group.updated_at = now;
        if group.members.is_empty() {
            group.state = KIP848GroupState::empty;
        }
        let group_id = group.group_id.clone();
        self.groups.insert(group_id.clone(), Box::new(group));
        self.compute_assignment_for(&group_id)?;
        Ok(HeartbeatResult {
            error_code: err_code(crate::domain::ErrorCode::none),
            error_message: None,
            member_id: removed.member_id,
            member_epoch: removed.member_epoch,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            assignment: Some(Vec::new()),
        })
    }

    pub fn handle_heartbeat(
        &mut self,
        mut group: KIP848ConsumerGroup,
        member_id: String,
        member_epoch: i32,
        subscribed_topic_names: Vec<String>,
        now: i64,
    ) -> Result<HeartbeatResult, String> {
        let Some(member) = group.members.get_mut(&member_id) else {
            return Ok(empty_heartbeat_result(
                member_id,
                0,
                self.heartbeat_interval_ms,
                crate::domain::ErrorCode::unknown_member_id,
                "unknown member",
            ));
        };
        if member_epoch != member.member_epoch {
            return Ok(empty_heartbeat_result(
                member_id,
                member.member_epoch,
                self.heartbeat_interval_ms,
                crate::domain::ErrorCode::illegal_generation,
                "member epoch mismatch",
            ));
        }
        member.last_heartbeat = now;
        if !subscribed_topic_names.is_empty() {
            member.subscribed_topic_names = subscribed_topic_names.clone();
            for t in subscribed_topic_names {
                group.subscribed_topics.insert(t, true);
            }
        }
        let assignment = member.assigned_partitions.clone();
        let epoch = member.member_epoch;
        group.updated_at = now;
        self.groups.insert(group.group_id.clone(), Box::new(group));
        Ok(HeartbeatResult {
            error_code: err_code(crate::domain::ErrorCode::none),
            error_message: None,
            member_id,
            member_epoch: epoch,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            assignment: Some(assignment),
        })
    }

    pub fn compute_assignment(&mut self, mut group: KIP848ConsumerGroup) -> Result<(), String> {
        let assignor_name = group.server_assignor.clone();
        let subscriptions: Vec<MemberSubscription> = group
            .members
            .values()
            .map(|m| MemberSubscription {
                member_id: m.member_id.clone(),
                instance_id: m.instance_id.clone(),
                rack_id: m.rack_id.clone(),
                topics: m.subscribed_topic_names.clone(),
                owned_partitions: m.assigned_partitions.clone(),
            })
            .collect();
        let mut topic_names: Vec<String> = group.subscribed_topics.keys().cloned().collect();
        for m in &subscriptions {
            for t in &m.topics {
                if !topic_names.contains(t) {
                    topic_names.push(t.clone());
                }
            }
        }
        topic_names.sort();
        let mut topics: HashMap<String, TopicMetadata> = HashMap::new();
        for name in topic_names {
            if let Ok(meta) = self.storage.get_topic(name.clone()) {
                topics.insert(
                    name.clone(),
                    TopicMetadata {
                        topic_id: meta.topic_id,
                        topic_name: meta.name,
                        partition_count: meta.partition_count,
                    },
                );
            }
        }
        let assignment = if let Some(assignor) = self.assignors.get_mut(&assignor_name) {
            assignor.assign(subscriptions, topics)?
        } else {
            return Err(format!("unknown assignor: {}", assignor_name));
        };
        group.target_assignment = assignment.clone();
        group.current_assignment = assignment.clone();
        group.assignment_epoch += 1;
        group.state = if group.members.is_empty() {
            KIP848GroupState::empty
        } else {
            KIP848GroupState::stable
        };
        group.updated_at = now_ms();
        for m in group.members.values_mut() {
            m.assigned_partitions = assignment.get(&m.member_id).cloned().unwrap_or_default();
            m.state = MemberState::stable;
        }
        self.groups.insert(group.group_id.clone(), Box::new(group));
        Ok(())
    }

    pub fn get_group(&self, group_id: String) -> Option<Box<KIP848ConsumerGroup>> {
        self.groups.get(&group_id).cloned()
    }

    pub fn list_groups(&self) -> Vec<Box<KIP848ConsumerGroup>> {
        let mut ids: Vec<&String> = self.groups.keys().collect();
        ids.sort();
        ids.into_iter()
            .filter_map(|id| self.groups.get(id).cloned())
            .collect()
    }

    pub fn expire_members(&mut self) -> Result<(), String> {
        let now = now_ms();
        let ids: Vec<String> = self.groups.keys().cloned().collect();
        for id in ids {
            let Some(g) = self.groups.get(&id).cloned() else {
                continue;
            };
            let mut g = *g;
            let expired: Vec<String> = g
                .members
                .values()
                .filter(|m| now - m.last_heartbeat > m.session_timeout_ms as i64)
                .map(|m| m.member_id.clone())
                .collect();
            if expired.is_empty() {
                continue;
            }
            for mid in &expired {
                g.members.remove(mid);
            }
            g.group_epoch += 1;
            g.updated_at = now;
            if g.members.is_empty() {
                g.state = KIP848GroupState::empty;
            }
            let empty = g.members.is_empty();
            self.groups.insert(id.clone(), Box::new(g));
            if !empty {
                self.compute_assignment_for(&id)?;
            }
        }
        Ok(())
    }
}

pub struct KIP848GroupCoordinator {
    pub assignors: HashMap<String, Box<dyn crate::service::group::ServerAssignor>>,
    pub default_assignor: String,
    pub storage: Box<dyn crate::service::port::TopicStoragePort>,
    pub groups: HashMap<String, Box<KIP848ConsumerGroup>>,
    pub heartbeat_interval_ms: i32,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
}

pub fn new_kip848_coordinator(
    storage: Box<dyn crate::service::port::TopicStoragePort>,
) -> Box<KIP848GroupCoordinator> {
    let mut assignors: HashMap<String, Box<dyn crate::service::group::ServerAssignor>> =
        HashMap::new();
    assignors.insert(
        "range".to_string(),
        crate::service::group::kip848_assignors::new_range_assignor(),
    );
    assignors.insert(
        "roundrobin".to_string(),
        crate::service::group::kip848_assignors::new_round_robin_assignor(),
    );
    assignors.insert(
        "sticky".to_string(),
        crate::service::group::kip848_assignors::new_sticky_assignor(),
    );
    assignors.insert(
        "cooperative-sticky".to_string(),
        crate::service::group::kip848_assignors::new_cooperative_sticky_assignor(),
    );
    assignors.insert(
        "uniform".to_string(),
        crate::service::group::kip848_assignors::new_uniform_assignor(),
    );
    Box::new(KIP848GroupCoordinator {
        assignors,
        default_assignor: "range".to_string(),
        storage,
        groups: HashMap::new(),
        heartbeat_interval_ms: 3000,
        session_timeout_ms: 45000,
        rebalance_timeout_ms: 300000,
    })
}

pub struct HeartbeatResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    pub assignment: Option<Vec<TopicPartition>>,
}

#[allow(dead_code)]
fn _unused(_: Option<Box<dyn ServerAssignor>>) {}
