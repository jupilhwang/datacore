// Share partition manager: record acquisition, acknowledgement, and persistence.

use crate::domain::{
    AcknowledgeType, AcknowledgementBatch, AcquiredRecord, AcquiredRecordInfo, RecordState,
    ShareAcknowledgeResult, SharePartition,
};
use std::collections::{HashMap, HashSet};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn partition_key(group_id: &str, topic_name: &str, partition: i32) -> String {
    format!("{}:{}:{}", group_id, topic_name, partition)
}

impl SharePartitionManager {
    pub fn set_logger(&mut self, logger: Box<dyn crate::service::port::LoggerPort>) {
        self.logger = logger;
    }

    pub fn get_or_create_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Box<SharePartition> {
        self.get_or_create_partition_internal(group_id, topic_name, partition)
    }

    pub fn get_partition(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<Box<SharePartition>> {
        self.partitions
            .get(&partition_key(&group_id, &topic_name, partition))
            .cloned()
    }

    pub fn delete_partitions_for_group(&mut self, group_id: String) {
        let prefix = format!("{}:", group_id);
        let keys: Vec<String> = self
            .partitions
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        for key in keys {
            if let Some(sp) = self.partitions.remove(&key) {
                let _ = self.share_storage.delete_share_partition_state(
                    sp.group_id.clone(),
                    sp.topic_name.clone(),
                    sp.partition,
                );
            }
        }
    }

    pub fn get_partition_stats(&mut self, group_id: String) -> (isize, i64, i64, i64, i64) {
        let prefix = format!("{}:", group_id);
        let mut count = 0isize;
        let mut acquired = 0i64;
        let mut acked = 0i64;
        let mut released = 0i64;
        let mut rejected = 0i64;
        for (k, sp) in &self.partitions {
            if k.starts_with(&prefix) {
                count += 1;
                acquired += sp.total_acquired;
                acked += sp.total_acknowledged;
                released += sp.total_released;
                rejected += sp.total_rejected;
            }
        }
        (count, acquired, acked, released, rejected)
    }

    pub fn acquire_records(
        &mut self,
        group_id: String,
        member_id: String,
        topic_name: String,
        partition: i32,
        max_records: isize,
        lock_duration_ms: i64,
        max_partition_locks: isize,
    ) -> Vec<AcquiredRecordInfo> {
        if max_records <= 0 {
            return Vec::new();
        }
        let sp =
            self.get_or_create_partition_internal(group_id.clone(), topic_name.clone(), partition);
        let mut sp = *sp;
        let now = now_ms();
        let fetch = self.record_storage.fetch(
            topic_name.clone(),
            partition as isize,
            sp.start_offset,
            1024 * 1024,
        );
        let Ok(fetch) = fetch else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let lock_limit = if max_partition_locks > 0 {
            max_partition_locks as usize
        } else {
            usize::MAX
        };
        if sp.acquired_records.len() >= lock_limit {
            return out;
        }
        for (i, record) in fetch.records.iter().enumerate() {
            if out.len() >= max_records as usize || sp.acquired_records.len() >= lock_limit {
                break;
            }
            let offset = fetch.first_offset + i as i64;
            sp.record_states
                .entry(offset)
                .or_insert(RecordState::available);
            if offset + 1 > sp.end_offset {
                sp.end_offset = offset + 1;
            }
            if sp.record_states.get(&offset) != Some(&RecordState::available) {
                continue;
            }
            if sp.acquired_records.contains_key(&offset) {
                continue;
            }
            let delivery_count = sp.delivery_counts.get(&offset).copied().unwrap_or(0) + 1;
            sp.delivery_counts.insert(offset, delivery_count);
            sp.record_states.insert(offset, RecordState::acquired);
            sp.acquired_records.insert(
                offset,
                AcquiredRecord {
                    offset,
                    member_id: member_id.clone(),
                    delivery_count,
                    acquired_at: now,
                    lock_expires_at: now + lock_duration_ms,
                },
            );
            sp.total_acquired += 1;
            out.push(AcquiredRecordInfo {
                offset,
                delivery_count,
                timestamp: record.timestamp,
            });
        }
        let key = partition_key(&group_id, &topic_name, partition);
        self.partitions.insert(key, Box::new(sp));
        out
    }

    pub fn acknowledge_records(
        &mut self,
        group_id: String,
        member_id: String,
        batch: AcknowledgementBatch,
        delivery_attempt_limit: i32,
    ) -> ShareAcknowledgeResult {
        let key = partition_key(&group_id, &batch.topic_name, batch.partition);
        let Some(sp) = self.partitions.get(&key).cloned() else {
            return ShareAcknowledgeResult {
                topic_name: batch.topic_name,
                partition: batch.partition,
                error_code: crate::domain::ErrorCode::unknown_topic_or_partition as i16,
                error_message: "share partition not found".to_string(),
            };
        };
        let mut sp = *sp;
        let gaps: HashSet<i64> = batch.gap_offsets.iter().copied().collect();
        let mut offset = batch.first_offset;
        while offset <= batch.last_offset {
            if !gaps.contains(&offset) {
                if let Some(acq) = sp.acquired_records.get(&offset).cloned() {
                    if acq.member_id == member_id {
                        sp.acquired_records.remove(&offset);
                        match batch.acknowledge_type {
                            AcknowledgeType::accept => {
                                sp.record_states.insert(offset, RecordState::acknowledged);
                                sp.total_acknowledged += 1;
                            }
                            AcknowledgeType::release => {
                                sp.record_states.insert(offset, RecordState::available);
                                sp.total_released += 1;
                            }
                            AcknowledgeType::reject => {
                                sp.total_rejected += 1;
                                if acq.delivery_count >= delivery_attempt_limit {
                                    sp.record_states.insert(offset, RecordState::archived);
                                } else {
                                    sp.record_states.insert(offset, RecordState::available);
                                }
                            }
                        }
                    }
                }
            }
            offset += 1;
        }
        Self::advance_spso_internal_pub(&mut sp);
        self.partitions.insert(key, Box::new(sp.clone()));
        let _ = self.persist_state(Box::new(sp));
        ShareAcknowledgeResult {
            topic_name: batch.topic_name,
            partition: batch.partition,
            error_code: crate::domain::ErrorCode::none as i16,
            error_message: String::new(),
        }
    }

    pub fn release_expired_locks_with_limits(&mut self, _group_limits: HashMap<String, i32>) {
        let now = now_ms();
        let keys: Vec<String> = self.partitions.keys().cloned().collect();
        for key in keys {
            let Some(sp) = self.partitions.get(&key).cloned() else {
                continue;
            };
            let mut sp = *sp;
            let expired: Vec<i64> = sp
                .acquired_records
                .values()
                .filter(|a| a.lock_expires_at <= now)
                .map(|a| a.offset)
                .collect();
            if expired.is_empty() {
                continue;
            }
            for off in expired {
                sp.acquired_records.remove(&off);
                sp.record_states.insert(off, RecordState::available);
                sp.total_released += 1;
            }
            self.partitions.insert(key, Box::new(sp.clone()));
            let _ = self.persist_state(Box::new(sp));
        }
    }

    pub fn release_member_records(&mut self, group_id: String, member_id: String) {
        self.release_member_records_internal(group_id, member_id);
    }

    pub fn release_member_records_internal(&mut self, group_id: String, member_id: String) {
        let prefix = format!("{}:", group_id);
        let keys: Vec<String> = self
            .partitions
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        for key in keys {
            let Some(sp) = self.partitions.get(&key).cloned() else {
                continue;
            };
            let mut sp = *sp;
            let owned: Vec<i64> = sp
                .acquired_records
                .values()
                .filter(|a| a.member_id == member_id)
                .map(|a| a.offset)
                .collect();
            if owned.is_empty() {
                continue;
            }
            for off in owned {
                sp.acquired_records.remove(&off);
                sp.record_states.insert(off, RecordState::available);
                sp.total_released += 1;
            }
            self.partitions.insert(key, Box::new(sp.clone()));
            let _ = self.persist_state(Box::new(sp));
        }
    }

    pub fn get_or_create_partition_internal(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Box<SharePartition> {
        let key = partition_key(&group_id, &topic_name, partition);
        if !self.partitions.contains_key(&key) {
            let sp = if let Some(state) = self.share_storage.load_share_partition_state(
                group_id.clone(),
                topic_name.clone(),
                partition,
            ) {
                state.to_partition()
            } else {
                crate::domain::new_share_partition(
                    topic_name.clone(),
                    partition,
                    group_id.clone(),
                    0,
                )
            };
            self.partitions.insert(key.clone(), Box::new(sp));
        }
        self.partitions.get(&key).cloned().unwrap_or_else(|| {
            Box::new(crate::domain::new_share_partition(
                topic_name, partition, group_id, 0,
            ))
        })
    }

    pub fn advance_spso_internal(&mut self, mut sp: SharePartition) {
        Self::advance_spso_internal_pub(&mut sp);
        let key = partition_key(&sp.group_id, &sp.topic_name, sp.partition);
        self.partitions.insert(key, Box::new(sp));
    }

    fn advance_spso_internal_pub(sp: &mut SharePartition) {
        while sp.start_offset < sp.end_offset {
            match sp.record_states.get(&sp.start_offset) {
                Some(RecordState::acknowledged) | Some(RecordState::archived) => {
                    sp.start_offset += 1;
                }
                _ => break,
            }
        }
    }

    pub fn persist_state(&mut self, sp: Box<SharePartition>) -> Result<(), String> {
        self.share_storage.save_share_partition_state(sp.to_state())
    }

    pub fn load_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartition> {
        self.share_storage
            .load_share_partition_state(group_id, topic_name, partition)
            .map(|s| s.to_partition())
    }

    pub fn persist_all_states(&mut self) -> Result<(), String> {
        let states: Vec<_> = self.partitions.values().map(|sp| sp.to_state()).collect();
        for state in states {
            self.share_storage.save_share_partition_state(state)?;
        }
        Ok(())
    }

    pub fn load_all_states(&mut self, group_id: String) {
        let states = self.share_storage.load_all_share_partition_states(group_id);
        for state in states {
            let sp = state.to_partition();
            let key = partition_key(&sp.group_id, &sp.topic_name, sp.partition);
            self.partitions.insert(key, Box::new(sp));
        }
    }
}

pub struct SharePartitionManager {
    pub partitions: HashMap<String, Box<SharePartition>>,
    pub record_storage: Box<dyn crate::service::port::RecordStoragePort>,
    pub share_storage: Box<dyn crate::service::port::SharePartitionPort>,
    pub lock: std::sync::RwLock<()>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
}

pub fn new_share_partition_manager(
    record_storage: Box<dyn crate::service::port::RecordStoragePort>,
    share_storage: Box<dyn crate::service::port::SharePartitionPort>,
) -> Box<SharePartitionManager> {
    Box::new(SharePartitionManager {
        partitions: HashMap::new(),
        record_storage,
        share_storage,
        lock: std::sync::RwLock::new(()),
        logger: crate::service::port::logger_port::new_noop_logger(),
    })
}
