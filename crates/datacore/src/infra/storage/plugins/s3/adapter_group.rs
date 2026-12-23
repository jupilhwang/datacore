// Consumer group and offset storage over S3 objects.

use crate::domain::{
    ConsumerGroup, GroupInfo, GroupMember, GroupState, OffsetFetchResult, PartitionOffset,
    TopicPartition,
};
use serde_json::{json, Value};

fn now_ms_ag() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn group_to_json(g: &ConsumerGroup) -> Value {
    json!({
        "group_id": g.group_id,
        "generation_id": g.generation_id,
        "protocol_type": g.protocol_type,
        "protocol": g.protocol,
        "leader": g.leader,
        "state": g.state.str(),
        "members": g.members.iter().map(|m| json!({
            "member_id": m.member_id, "group_instance_id": m.group_instance_id,
            "client_id": m.client_id, "client_host": m.client_host,
            "metadata": m.metadata, "assignment": m.assignment
        })).collect::<Vec<_>>(),
    })
}

fn group_from_json(v: &Value) -> ConsumerGroup {
    let state = match v.get("state").and_then(|x| x.as_str()).unwrap_or("Empty") {
        "PreparingRebalance" => GroupState::preparing_rebalance,
        "CompletingRebalance" => GroupState::completing_rebalance,
        "Stable" => GroupState::stable,
        "Dead" => GroupState::dead,
        _ => GroupState::empty,
    };
    let members: Vec<GroupMember> = v
        .get("members")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .map(|m| GroupMember {
                    member_id: m
                        .get("member_id")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    group_instance_id: m
                        .get("group_instance_id")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    client_id: m
                        .get("client_id")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    client_host: m
                        .get("client_host")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    metadata: m
                        .get("metadata")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|x| x.as_u64().map(|n| n as u8))
                                .collect()
                        })
                        .unwrap_or_default(),
                    assignment: m
                        .get("assignment")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|x| x.as_u64().map(|n| n as u8))
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let members_map = members
        .iter()
        .enumerate()
        .map(|(i, m)| (m.member_id.clone(), i as isize))
        .collect();
    ConsumerGroup {
        group_id: v
            .get("group_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        generation_id: v.get("generation_id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
        protocol_type: v
            .get("protocol_type")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        protocol: v
            .get("protocol")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        leader: v
            .get("leader")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        state,
        members,
        members_map,
    }
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn save_group(&mut self, group: ConsumerGroup) -> Result<(), String> {
        let key = self.group_key(group.group_id.clone());
        let data = group_to_json(&group).to_string().into_bytes();
        self.put_object(key.clone(), data)?;
        let etag = self.object_etags.get(&key).cloned().unwrap_or_default();
        self.cache.group_cache.insert(
            group.group_id.clone(),
            crate::infra::storage::plugins::s3::CachedGroup {
                group,
                etag,
                cached_at: now_ms_ag(),
            },
        );
        Ok(())
    }
    pub fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        if let Some(c) = self.cache.group_cache.get(&group_id) {
            return Ok(c.group.clone());
        }
        let key = self.group_key(group_id.clone());
        let (data, etag) = self.get_object(key, 0, -1)?;
        let v: Value = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        let group = group_from_json(&v);
        self.cache.group_cache.insert(
            group_id,
            crate::infra::storage::plugins::s3::CachedGroup {
                group: group.clone(),
                etag,
                cached_at: now_ms_ag(),
            },
        );
        Ok(group)
    }
    pub fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        let key = self.group_key(group_id.clone());
        self.delete_object(key)?;
        self.cache.group_cache.remove(&group_id);
        self.cache.offset_cache.remove(&group_id);
        Ok(())
    }
    pub fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        let mut ids: Vec<String> = self.cache.group_cache.keys().cloned().collect();
        if ids.is_empty() {
            let prefix = self.s3_key("groups/");
            for key in self
                .object_store
                .keys()
                .filter(|k| k.starts_with(&prefix) && k.ends_with("/group.json"))
            {
                if let Some(rest) = key.strip_prefix(&prefix) {
                    if let Some(id) = rest.split('/').next() {
                        ids.push(id.to_string());
                    }
                }
            }
        }
        ids.sort();
        let mut out = Vec::new();
        for id in ids {
            if let Ok(g) = self.load_group(id) {
                out.push(GroupInfo {
                    group_id: g.group_id,
                    protocol_type: g.protocol_type,
                    state: g.state.str(),
                });
            }
        }
        Ok(out)
    }
    pub fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        self.record_commit_start_metrics(offsets.len() as isize);
        let mut succeeded = Vec::new();
        for o in offsets {
            let key = self.offset_key(group_id.clone(), o.topic.clone(), o.partition);
            let v = json!({"offset": o.offset, "leader_epoch": o.leader_epoch, "metadata": o.metadata, "committed_at": now_ms_ag()});
            self.put_object(key, v.to_string().into_bytes())?;
            succeeded.push(o);
        }
        self.update_offset_cache(group_id.clone(), succeeded.clone());
        self.record_commit_success_metrics(succeeded.len() as isize);
        Ok(())
    }
    pub fn record_commit_start_metrics(&mut self, count: isize) {
        self.metrics_collector.data.offset_commit_count += count as i64;
    }
    pub fn update_offset_cache(&mut self, group_id: String, succeeded: Vec<PartitionOffset>) {
        let entry = self.cache.offset_cache.entry(group_id).or_default();
        for o in succeeded {
            entry.insert(format!("{}:{}", o.topic, o.partition), o.offset);
        }
    }
    pub fn record_commit_success_metrics(&mut self, count: isize) {
        self.metrics_collector.data.offset_commit_success_count += count as i64;
    }
    pub fn fetch_single_offset(
        &mut self,
        group_id: String,
        part: TopicPartition,
        ch: std::sync::mpsc::Sender<OffsetFetchItem>,
    ) {
        let results = self.fetch_offsets(group_id, vec![part]).unwrap_or_default();
        if let Some(result) = results.into_iter().next() {
            let _ = ch.send(OffsetFetchItem { result });
        }
    }
    pub fn resolve_cached_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> (Vec<OffsetFetchResult>, Vec<TopicPartition>) {
        let mut results = Vec::new();
        let mut missing = Vec::new();
        let cached = self
            .cache
            .offset_cache
            .get(&group_id)
            .cloned()
            .unwrap_or_default();
        for p in partitions {
            if let Some(off) = cached.get(&format!("{}:{}", p.topic, p.partition)) {
                results.push(OffsetFetchResult {
                    topic: p.topic,
                    partition: p.partition,
                    offset: *off,
                    metadata: String::new(),
                    error_code: 0,
                });
            } else {
                missing.push(p);
            }
        }
        (results, missing)
    }
    pub fn fetch_offsets_from_s3(
        &mut self,
        group_id: String,
        s3_partitions: Vec<TopicPartition>,
    ) -> Vec<OffsetFetchResult> {
        let mut out = Vec::new();
        for p in s3_partitions {
            let key = self.offset_key(group_id.clone(), p.topic.clone(), p.partition);
            let offset = match self.get_object(key, 0, -1) {
                Ok((data, _)) => serde_json::from_slice::<Value>(&data)
                    .ok()
                    .and_then(|v| v.get("offset").and_then(|x| x.as_i64()))
                    .unwrap_or(-1),
                Err(_) => -1,
            };
            out.push(OffsetFetchResult {
                topic: p.topic,
                partition: p.partition,
                offset,
                metadata: String::new(),
                error_code: 0,
            });
        }
        out
    }
    pub fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<OffsetFetchResult>, String> {
        let (mut results, missing) = self.resolve_cached_offsets(group_id.clone(), partitions);
        results.extend(self.fetch_offsets_from_s3(group_id, missing));
        Ok(results)
    }
}

pub fn extract_group_ids_from_objects(
    objects: Vec<crate::service::port::ObjectInfo>,
) -> Vec<String> {
    let mut ids = Vec::new();
    for obj in objects {
        if let Some(rest) = obj.key.split("groups/").nth(1) {
            if let Some(id) = rest.split('/').next() {
                if !id.is_empty() && !ids.contains(&id.to_string()) {
                    ids.push(id.to_string());
                }
            }
        }
    }
    ids
}

pub struct OffsetFetchItem {
    pub result: OffsetFetchResult,
}
