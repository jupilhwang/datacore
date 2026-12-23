// Share group coordinator (KIP-932 style shared subscriptions).

use crate::domain::{
    AcknowledgementBatch, AcquiredRecordInfo, ShareAcknowledgeResult, ShareGroup, ShareGroupConfig,
    ShareGroupState, ShareMember, ShareMemberState, SharePartition, SharePartitionAssignment,
    ShareSession, ShareSessionPartition,
};
use crate::service::group::share_assignor::{ShareMemberSubscription, ShareTopicMetadata};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

static SHARE_MEMBER_COUNTER: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl ShareGroupCoordinator {
    pub fn get_or_create_group(&mut self, group_id: String) -> Box<ShareGroup> {
        self.get_or_create_group_internal(group_id)
    }

    pub fn get_group(&mut self, group_id: String) -> Option<Box<ShareGroup>> {
        self.groups.get(&group_id).cloned()
    }

    pub fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        if self.groups.remove(&group_id).is_none() {
            return Err(format!("group not found: {}", group_id));
        }
        self.partition_manager
            .delete_partitions_for_group(group_id.clone());
        self.session_manager.delete_sessions_for_group(group_id);
        Ok(())
    }

    pub fn list_groups(&mut self) -> Vec<String> {
        let mut ids: Vec<String> = self.groups.keys().cloned().collect();
        ids.sort();
        ids
    }

    pub fn heartbeat(&mut self, req: ShareGroupHeartbeatRequest) -> ShareGroupHeartbeatResponse {
        if req.group_id.is_empty() {
            return ShareGroupHeartbeatResponse {
                error_code: crate::domain::ErrorCode::invalid_group_id as i16,
                error_message: "group id is required".to_string(),
                member_id: req.member_id,
                member_epoch: 0,
                heartbeat_interval: self.config.heartbeat_interval_ms,
                assignment: Vec::new(),
                should_compute_assignment: false,
            };
        }
        let mut group = *self.get_or_create_group_internal(req.group_id.clone());
        let now = now_ms();
        let member_id = if req.member_id.is_empty() {
            generate_member_id()
        } else {
            req.member_id.clone()
        };
        let mut should_compute = false;
        if let Some(member) = group.members.get(&member_id).cloned() {
            let mut member = *member;
            if req.member_epoch != 0 && req.member_epoch != member.member_epoch {
                return ShareGroupHeartbeatResponse {
                    error_code: crate::domain::ErrorCode::illegal_generation as i16,
                    error_message: "member epoch mismatch".to_string(),
                    member_id,
                    member_epoch: member.member_epoch,
                    heartbeat_interval: group.heartbeat_interval_ms,
                    assignment: member.assigned_partitions.clone(),
                    should_compute_assignment: false,
                };
            }
            let changed = member.subscribed_topic_names != req.subscribed_topic_names
                || member.rack_id != req.rack_id;
            member.rack_id = req.rack_id.clone();
            member.subscribed_topic_names = req.subscribed_topic_names.clone();
            member.last_heartbeat = now;
            if changed {
                should_compute = true;
            }
            group.members.insert(member_id.clone(), Box::new(member));
        } else {
            let member = ShareMember {
                member_id: member_id.clone(),
                rack_id: req.rack_id.clone(),
                client_id: String::new(),
                client_host: String::new(),
                subscribed_topic_names: req.subscribed_topic_names.clone(),
                member_epoch: 1,
                state: ShareMemberState::stable,
                assigned_partitions: Vec::new(),
                last_heartbeat: now,
                joined_at: now,
            };
            for t in &req.subscribed_topic_names {
                group.subscribed_topics.insert(t.clone(), true);
            }
            group.members.insert(member_id.clone(), Box::new(member));
            group.group_epoch += 1;
            should_compute = true;
        }
        group.updated_at = now;
        if should_compute {
            group.state = ShareGroupState::empty;
            self.compute_assignment(group.clone());
            if let Some(g) = self.groups.get(&group.group_id) {
                group = *g.clone();
            }
        } else {
            self.groups
                .insert(group.group_id.clone(), Box::new(group.clone()));
        }
        let (member_epoch, assignment) = group
            .members
            .get(&member_id)
            .map(|m| (m.member_epoch, m.assigned_partitions.clone()))
            .unwrap_or((1, Vec::new()));
        ShareGroupHeartbeatResponse {
            error_code: crate::domain::ErrorCode::none as i16,
            error_message: String::new(),
            member_id,
            member_epoch,
            heartbeat_interval: group.heartbeat_interval_ms,
            assignment,
            should_compute_assignment: should_compute,
        }
    }

    pub fn leave_group(&mut self, group_id: String, member_id: String) -> Result<(), String> {
        let Some(g) = self.groups.get(&group_id).cloned() else {
            return Err(format!("group not found: {}", group_id));
        };
        let mut group = *g;
        if group.members.remove(&member_id).is_none() {
            return Err(format!("member not found: {}", member_id));
        }
        group.group_epoch += 1;
        group.updated_at = now_ms();
        self.partition_manager
            .release_member_records(group_id.clone(), member_id.clone());
        self.session_manager.delete_session(group_id, member_id);
        if group.members.is_empty() {
            group.state = ShareGroupState::empty;
            self.groups.insert(group.group_id.clone(), Box::new(group));
        } else {
            self.groups
                .insert(group.group_id.clone(), Box::new(group.clone()));
            self.compute_assignment(group);
        }
        Ok(())
    }

    pub fn remove_expired_members(&mut self) {
        let now = now_ms();
        let ids: Vec<String> = self.groups.keys().cloned().collect();
        for id in ids {
            let Some(g) = self.groups.get(&id).cloned() else {
                continue;
            };
            let mut group = *g;
            let expired: Vec<String> = group
                .members
                .values()
                .filter(|m| now - m.last_heartbeat > group.session_timeout_ms as i64)
                .map(|m| m.member_id.clone())
                .collect();
            if expired.is_empty() {
                continue;
            }
            for mid in &expired {
                group.members.remove(mid);
                self.partition_manager
                    .release_member_records(id.clone(), mid.clone());
                self.session_manager.delete_session(id.clone(), mid.clone());
            }
            group.group_epoch += 1;
            group.updated_at = now;
            if group.members.is_empty() {
                group.state = ShareGroupState::empty;
                self.groups.insert(id.clone(), Box::new(group));
            } else {
                self.groups.insert(id.clone(), Box::new(group.clone()));
                self.compute_assignment(group);
            }
        }
        self.session_manager
            .expire_sessions(self.config.session_timeout_ms as i64);
    }

    pub fn compute_assignment(&mut self, mut group: ShareGroup) {
        let subscriptions: Vec<ShareMemberSubscription> = group
            .members
            .values()
            .map(|m| ShareMemberSubscription {
                member_id: m.member_id.clone(),
                rack_id: m.rack_id.clone(),
                topics: m.subscribed_topic_names.clone(),
            })
            .collect();
        let mut topic_names: Vec<String> = group.subscribed_topics.keys().cloned().collect();
        for s in &subscriptions {
            for t in &s.topics {
                if !topic_names.contains(t) {
                    topic_names.push(t.clone());
                }
            }
        }
        topic_names.sort();
        let mut topics: HashMap<String, ShareTopicMetadata> = HashMap::new();
        for name in topic_names {
            if let Ok(meta) = self.storage.get_topic(name.clone()) {
                topics.insert(
                    name.clone(),
                    ShareTopicMetadata {
                        topic_id: meta.topic_id,
                        topic_name: meta.name,
                        partition_count: meta.partition_count,
                    },
                );
            }
        }
        let assignment = self.assignor.assign(subscriptions, topics);
        group.target_assignment = assignment.clone();
        group.assignment_epoch += 1;
        group.state = if group.members.is_empty() {
            ShareGroupState::empty
        } else {
            ShareGroupState::stable
        };
        group.updated_at = now_ms();
        for member in group.members.values_mut() {
            member.assigned_partitions = assignment
                .get(&member.member_id)
                .cloned()
                .unwrap_or_default();
            member.state = ShareMemberState::stable;
        }
        self.groups.insert(group.group_id.clone(), Box::new(group));
    }

    pub fn get_or_create_group_internal(&mut self, group_id: String) -> Box<ShareGroup> {
        if !self.groups.contains_key(&group_id) {
            let group = crate::domain::new_share_group(group_id.clone(), self.config.clone());
            self.groups.insert(group_id.clone(), Box::new(group));
        }
        self.groups.get(&group_id).cloned().unwrap_or_else(|| {
            Box::new(crate::domain::new_share_group(
                group_id,
                self.config.clone(),
            ))
        })
    }

    pub fn get_or_create_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Box<SharePartition> {
        self.partition_manager
            .get_or_create_partition(group_id, topic_name, partition)
    }

    pub fn get_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<Box<SharePartition>> {
        self.partition_manager
            .get_partition(group_id, topic_name, partition)
    }

    pub fn acquire_records(
        &mut self,
        group_id: String,
        member_id: String,
        topic_name: String,
        partition: i32,
        max_records: isize,
    ) -> Vec<AcquiredRecordInfo> {
        let (lock_ms, max_locks) = self
            .groups
            .get(&group_id)
            .map(|g| {
                (
                    g.record_lock_duration_ms as i64,
                    g.max_partition_locks as isize,
                )
            })
            .unwrap_or((
                self.config.record_lock_duration_ms as i64,
                self.config.max_partition_locks as isize,
            ));
        self.partition_manager.acquire_records(
            group_id,
            member_id,
            topic_name,
            partition,
            max_records,
            lock_ms,
            max_locks,
        )
    }

    pub fn acknowledge_records(
        &mut self,
        group_id: String,
        member_id: String,
        batch: AcknowledgementBatch,
    ) -> ShareAcknowledgeResult {
        let limit = self
            .groups
            .get(&group_id)
            .map(|g| g.delivery_attempt_limit)
            .unwrap_or(self.config.delivery_attempt_limit);
        self.partition_manager
            .acknowledge_records(group_id, member_id, batch, limit)
    }

    pub fn release_expired_locks(&mut self) {
        let limits: HashMap<String, i32> = self
            .groups
            .iter()
            .map(|(id, g)| (id.clone(), g.max_partition_locks))
            .collect();
        self.partition_manager
            .release_expired_locks_with_limits(limits);
    }

    pub fn get_or_create_session(
        &mut self,
        group_id: String,
        member_id: String,
    ) -> Box<ShareSession> {
        self.session_manager
            .get_or_create_session(group_id, member_id)
    }

    pub fn update_session(
        &mut self,
        group_id: String,
        member_id: String,
        epoch: i32,
        partitions_to_add: Vec<ShareSessionPartition>,
        partitions_to_remove: Vec<ShareSessionPartition>,
    ) -> Result<Box<ShareSession>, String> {
        self.session_manager.update_session(
            group_id,
            member_id,
            epoch,
            partitions_to_add,
            partitions_to_remove,
        )
    }

    pub fn close_session(&mut self, group_id: String, member_id: String) {
        self.session_manager.close_session(group_id, member_id);
    }

    pub fn get_stats(&mut self, group_id: String) -> ShareGroupStats {
        let member_count = self
            .groups
            .get(&group_id)
            .map(|g| g.members.len() as isize)
            .unwrap_or(0);
        let (partition_count, acquired, acked, released, rejected) =
            self.partition_manager.get_partition_stats(group_id.clone());
        ShareGroupStats {
            group_id,
            member_count,
            partition_count,
            total_acquired: acquired,
            total_acknowledged: acked,
            total_released: released,
            total_rejected: rejected,
        }
    }
}

pub struct ShareGroupCoordinator {
    pub groups: HashMap<String, Box<ShareGroup>>,
    pub config: ShareGroupConfig,
    pub storage: Box<dyn crate::service::port::TopicStoragePort>,
    pub record_storage: Box<dyn crate::service::port::RecordStoragePort>,
    pub share_storage: Box<dyn crate::service::port::SharePartitionPort>,
    pub lock: std::sync::RwLock<()>,
    pub assignor: Box<crate::service::group::ShareGroupSimpleAssignor>,
    pub partition_manager: Box<crate::service::group::SharePartitionManager>,
    pub session_manager: Box<crate::service::group::ShareSessionManager>,
}

pub fn new_share_group_coordinator(
    storage: Box<dyn crate::service::port::TopicStoragePort>,
    record_storage: Box<dyn crate::service::port::RecordStoragePort>,
    share_storage: Box<dyn crate::service::port::SharePartitionPort>,
    config: ShareGroupConfig,
) -> Box<ShareGroupCoordinator> {
    let partition_manager = crate::service::group::share_partition::new_share_partition_manager(
        record_storage,
        share_storage,
    );
    Box::new(ShareGroupCoordinator {
        groups: HashMap::new(),
        config,
        storage,
        record_storage: Box::new(DummyRecordStorage),
        share_storage: Box::new(DummyShareStorage),
        lock: std::sync::RwLock::new(()),
        assignor: crate::service::group::share_assignor::new_simple_assignor(),
        partition_manager,
        session_manager: crate::service::group::share_session::new_share_session_manager(),
    })
}

pub type ShareGroupHeartbeatRequest = crate::service::port::ShareGroupHeartbeatRequest;

pub type ShareGroupHeartbeatResponse = crate::service::port::ShareGroupHeartbeatResponse;

pub struct ShareGroupStats {
    pub group_id: String,
    pub member_count: isize,
    pub partition_count: isize,
    pub total_acquired: i64,
    pub total_acknowledged: i64,
    pub total_released: i64,
    pub total_rejected: i64,
}

pub fn generate_member_id() -> String {
    let c = SHARE_MEMBER_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("share-member-{}-{}", now_ms(), c)
}

pub fn arrays_equal(a: Vec<String>, b: Vec<String>) -> bool {
    a == b
}

impl crate::service::port::ShareGroupCoordinatorPort for ShareGroupCoordinator {
    fn heartbeat(&mut self, req: ShareGroupHeartbeatRequest) -> ShareGroupHeartbeatResponse {
        ShareGroupCoordinator::heartbeat(self, req)
    }
    fn acquire_records(
        &mut self,
        group_id: String,
        member_id: String,
        topic_name: String,
        partition: i32,
        max_records: isize,
    ) -> Vec<AcquiredRecordInfo> {
        ShareGroupCoordinator::acquire_records(
            self,
            group_id,
            member_id,
            topic_name,
            partition,
            max_records,
        )
    }
    fn acknowledge_records(
        &mut self,
        group_id: String,
        member_id: String,
        batch: AcknowledgementBatch,
    ) -> ShareAcknowledgeResult {
        ShareGroupCoordinator::acknowledge_records(self, group_id, member_id, batch)
    }
    fn update_session(
        &mut self,
        group_id: String,
        member_id: String,
        epoch: i32,
        partitions_to_add: Vec<ShareSessionPartition>,
        partitions_to_remove: Vec<ShareSessionPartition>,
    ) -> Result<Box<ShareSession>, String> {
        ShareGroupCoordinator::update_session(
            self,
            group_id,
            member_id,
            epoch,
            partitions_to_add,
            partitions_to_remove,
        )
    }
    fn get_or_create_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Box<SharePartition> {
        ShareGroupCoordinator::get_or_create_partition(self, group_id, topic_name, partition)
    }
}

struct DummyRecordStorage;

impl crate::service::port::RecordStoragePort for DummyRecordStorage {
    fn append(
        &mut self,
        _topic: String,
        _partition: isize,
        _records: Vec<crate::domain::Record>,
        _required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        Err("record storage unavailable".to_string())
    }
    fn fetch(
        &mut self,
        _topic: String,
        _partition: isize,
        _offset: i64,
        _max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        Err("record storage unavailable".to_string())
    }
    fn delete_records(
        &mut self,
        _topic: String,
        _partition: isize,
        _before_offset: i64,
    ) -> Result<(), String> {
        Err("record storage unavailable".to_string())
    }
    fn get_partition_info(
        &mut self,
        _topic: String,
        _partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        Err("record storage unavailable".to_string())
    }
}

struct DummyShareStorage;

impl crate::service::port::SharePartitionPort for DummyShareStorage {
    fn save_share_partition_state(
        &mut self,
        _state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        Ok(())
    }
    fn load_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        None
    }
    fn delete_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Result<(), String> {
        Ok(())
    }
    fn load_all_share_partition_states(
        &mut self,
        _group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        Vec::new()
    }
}
