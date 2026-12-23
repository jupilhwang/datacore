// Share partition state persistence over S3 objects.

use crate::domain::{AcquiredRecordState, SharePartitionState};
use serde_json::{json, Value};
use std::collections::HashMap;

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        let key = self.share_partition_key(
            state.group_id.clone(),
            state.topic_name.clone(),
            state.partition as isize,
        );
        let j = share_partition_to_json(state.clone());
        let v = json!({
            "group_id": j.group_id, "topic_name": j.topic_name, "partition": j.partition,
            "start_offset": j.start_offset, "end_offset": j.end_offset,
            "record_states": j.record_states, "delivery_counts": j.delivery_counts,
            "total_acquired": j.total_acquired, "total_acknowledged": j.total_acknowledged,
            "total_released": j.total_released, "total_rejected": j.total_rejected,
            "acquired_records": j.acquired_records.iter().map(|(k, a)| (k.clone(), json!({
                "offset": a.offset, "member_id": a.member_id, "delivery_count": a.delivery_count,
                "acquired_at": a.acquired_at, "lock_expires_at": a.lock_expires_at
            }))).collect::<serde_json::Map<String, Value>>(),
        });
        self.put_object(key, v.to_string().into_bytes())?;
        self.share_states.insert(
            (
                state.group_id.clone(),
                state.topic_name.clone(),
                state.partition,
            ),
            state,
        );
        Ok(())
    }
    pub fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartitionState> {
        if let Some(s) = self
            .share_states
            .get(&(group_id.clone(), topic_name.clone(), partition))
        {
            return Some(s.clone());
        }
        let key =
            self.share_partition_key(group_id.clone(), topic_name.clone(), partition as isize);
        let (data, _) = self.get_object(key, 0, -1).ok()?;
        let v: Value = serde_json::from_slice(&data).ok()?;
        let record_states = v
            .get("record_states")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .filter_map(|(k, val)| {
                        k.parse::<i64>()
                            .ok()
                            .map(|kk| (kk, val.as_u64().unwrap_or(0) as u8))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let delivery_counts = v
            .get("delivery_counts")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .filter_map(|(k, val)| {
                        k.parse::<i64>()
                            .ok()
                            .map(|kk| (kk, val.as_i64().unwrap_or(0) as i32))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let acquired_records = v
            .get("acquired_records")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .filter_map(|(k, a)| {
                        k.parse::<i64>().ok().map(|kk| {
                            (
                                kk,
                                AcquiredRecordState {
                                    offset: a.get("offset").and_then(|x| x.as_i64()).unwrap_or(kk),
                                    member_id: a
                                        .get("member_id")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    delivery_count: a
                                        .get("delivery_count")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0)
                                        as i32,
                                    acquired_at: a
                                        .get("acquired_at")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0),
                                    lock_expires_at: a
                                        .get("lock_expires_at")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0),
                                },
                            )
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let state = SharePartitionState {
            group_id,
            topic_name,
            partition,
            start_offset: v.get("start_offset").and_then(|x| x.as_i64()).unwrap_or(0),
            end_offset: v.get("end_offset").and_then(|x| x.as_i64()).unwrap_or(0),
            record_states,
            acquired_records,
            delivery_counts,
            total_acquired: v
                .get("total_acquired")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            total_acknowledged: v
                .get("total_acknowledged")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            total_released: v
                .get("total_released")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            total_rejected: v
                .get("total_rejected")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
        };
        self.share_states.insert(
            (
                state.group_id.clone(),
                state.topic_name.clone(),
                state.partition,
            ),
            state.clone(),
        );
        Some(state)
    }
    pub fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        let key =
            self.share_partition_key(group_id.clone(), topic_name.clone(), partition as isize);
        self.share_states.remove(&(group_id, topic_name, partition));
        self.delete_object(key)
    }
    pub fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<SharePartitionState> {
        let prefix = self.s3_key(&format!("share/{}/", group_id));
        let keys: Vec<String> = self
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        let mut out = Vec::new();
        for key in keys {
            let rest = key.strip_prefix(&prefix).unwrap_or("");
            let parts: Vec<&str> = rest.split('/').collect();
            if parts.len() == 2 {
                if let Ok(partition) = parts[1].trim_end_matches(".json").parse::<i32>() {
                    if let Some(s) = self.load_share_partition_state(
                        group_id.clone(),
                        parts[0].to_string(),
                        partition,
                    ) {
                        out.push(s);
                    }
                }
            }
        }
        out
    }
}

pub struct SharePartitionStateJson {
    pub group_id: String,
    pub topic_name: String,
    pub partition: i32,
    pub start_offset: i64,
    pub end_offset: i64,
    pub record_states: HashMap<String, u8>,
    pub acquired_records: HashMap<String, AcquiredRecordState>,
    pub delivery_counts: HashMap<String, i32>,
    pub total_acquired: i64,
    pub total_acknowledged: i64,
    pub total_released: i64,
    pub total_rejected: i64,
}

pub fn share_partition_to_json(state: SharePartitionState) -> SharePartitionStateJson {
    SharePartitionStateJson {
        group_id: state.group_id,
        topic_name: state.topic_name,
        partition: state.partition,
        start_offset: state.start_offset,
        end_offset: state.end_offset,
        record_states: state
            .record_states
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
        acquired_records: state
            .acquired_records
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
        delivery_counts: state
            .delivery_counts
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
        total_acquired: state.total_acquired,
        total_acknowledged: state.total_acknowledged,
        total_released: state.total_released,
        total_rejected: state.total_rejected,
    }
}

pub fn share_partition_from_json(j: SharePartitionStateJson) -> SharePartitionState {
    SharePartitionState {
        group_id: j.group_id,
        topic_name: j.topic_name,
        partition: j.partition,
        start_offset: j.start_offset,
        end_offset: j.end_offset,
        record_states: j
            .record_states
            .into_iter()
            .filter_map(|(k, v)| k.parse::<i64>().ok().map(|kk| (kk, v)))
            .collect(),
        acquired_records: j
            .acquired_records
            .into_iter()
            .filter_map(|(k, v)| k.parse::<i64>().ok().map(|kk| (kk, v)))
            .collect(),
        delivery_counts: j
            .delivery_counts
            .into_iter()
            .filter_map(|(k, v)| k.parse::<i64>().ok().map(|kk| (kk, v)))
            .collect(),
        total_acquired: j.total_acquired,
        total_acknowledged: j.total_acknowledged,
        total_released: j.total_released,
        total_rejected: j.total_rejected,
    }
}
