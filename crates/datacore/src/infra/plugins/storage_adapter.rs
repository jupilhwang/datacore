// StoragePort adapter backed by a dynamically loaded JSON-RPC plugin instance.

use crate::domain::{
    AcquiredRecordState, AppendResult, ConsumerGroup, ControlRecordType, FetchResult, GroupInfo,
    GroupMember, GroupState, OffsetFetchResult, PartitionInfo, PartitionOffset, Record,
    SaslMechanism, ScramCredentials, SharePartitionState, StorageCapability, TopicConfig,
    TopicMetadata, TopicPartition, User,
};
use crate::infra::plugins::manager::PluginInstance;
use crate::service::port::{
    GroupStoragePort, HealthStatus, OffsetStoragePort, RecordStoragePort, SharePartitionPort,
    StorageHealthPort, StoragePort, TopicStoragePort,
};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub struct PluginStorageAdapter {
    instance: PluginInstance,
}

unsafe impl Send for PluginStorageAdapter {}

impl PluginStorageAdapter {
    pub fn new(instance: PluginInstance) -> Self {
        Self { instance }
    }

    fn call(&mut self, op: &str, args: Value) -> Result<Value, String> {
        self.instance.call_ok(op, args)
    }
}

fn arr_u8(v: &Value) -> Vec<u8> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_u64().map(|n| n as u8))
                .collect()
        })
        .unwrap_or_default()
}

fn map_strings(v: &Value) -> HashMap<String, String> {
    v.as_object()
        .map(|o| {
            o.iter()
                .map(|(k, val)| {
                    (
                        k.clone(),
                        val.as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| val.to_string().trim_matches('"').to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn topic_to_json(t: &TopicMetadata) -> Value {
    json!({
        "name": t.name,
        "topic_id": t.topic_id,
        "partition_count": t.partition_count,
        "config": t.config,
        "is_internal": t.is_internal,
    })
}

fn topic_from_json(v: &Value) -> Result<TopicMetadata, String> {
    let name = v
        .get("name")
        .and_then(|x| x.as_str())
        .ok_or_else(|| "plugin topic missing name".to_string())?
        .to_string();
    Ok(TopicMetadata {
        name,
        topic_id: arr_u8(v.get("topic_id").unwrap_or(&Value::Null)),
        partition_count: v
            .get("partition_count")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as isize,
        config: map_strings(v.get("config").unwrap_or(&Value::Null)),
        is_internal: v
            .get("is_internal")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
    })
}

fn config_to_json(c: &TopicConfig) -> Value {
    json!({
        "retention_ms": c.retention_ms,
        "retention_bytes": c.retention_bytes,
        "segment_bytes": c.segment_bytes,
        "cleanup_policy": c.cleanup_policy,
        "min_insync_replicas": c.min_insync_replicas,
        "max_message_bytes": c.max_message_bytes,
        "compression_type": c.compression_type,
    })
}

fn control_to_i64(c: ControlRecordType) -> i64 {
    match c {
        ControlRecordType::none => 0,
        ControlRecordType::abort => 1,
        ControlRecordType::commit => 2,
    }
}

fn control_from_i64(v: i64) -> ControlRecordType {
    match v {
        1 => ControlRecordType::abort,
        2 => ControlRecordType::commit,
        _ => ControlRecordType::none,
    }
}

fn record_to_json(r: &Record) -> Value {
    let headers: Map<String, Value> = r
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    json!({
        "key": r.key,
        "value": r.value,
        "headers": headers,
        "timestamp": r.timestamp,
        "compression_type": r.compression_type,
        "is_control_record": r.is_control_record,
        "control_type": control_to_i64(r.control_type),
        "producer_id": r.producer_id,
        "producer_epoch": r.producer_epoch,
    })
}

fn record_from_json(v: &Value) -> Result<Record, String> {
    let mut headers = HashMap::new();
    if let Some(obj) = v.get("headers").and_then(|x| x.as_object()) {
        for (k, val) in obj {
            headers.insert(k.clone(), arr_u8(val));
        }
    }
    Ok(Record {
        key: arr_u8(v.get("key").unwrap_or(&Value::Null)),
        value: arr_u8(v.get("value").unwrap_or(&Value::Null)),
        headers,
        timestamp: v.get("timestamp").and_then(|x| x.as_i64()).unwrap_or(0),
        compression_type: v
            .get("compression_type")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as u8,
        is_control_record: v
            .get("is_control_record")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
        control_type: control_from_i64(v.get("control_type").and_then(|x| x.as_i64()).unwrap_or(0)),
        producer_id: v.get("producer_id").and_then(|x| x.as_i64()).unwrap_or(-1),
        producer_epoch: v
            .get("producer_epoch")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1) as i16,
    })
}

fn group_to_json(g: &ConsumerGroup) -> Value {
    let members: Vec<Value> = g
        .members
        .iter()
        .map(|m| {
            json!({
                "member_id": m.member_id,
                "group_instance_id": m.group_instance_id,
                "client_id": m.client_id,
                "client_host": m.client_host,
                "metadata": m.metadata,
                "assignment": m.assignment,
            })
        })
        .collect();
    let maps: Map<String, Value> = g
        .members_map
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    json!({
        "group_id": g.group_id,
        "generation_id": g.generation_id,
        "protocol_type": g.protocol_type,
        "protocol": g.protocol,
        "leader": g.leader,
        "state": g.state.str(),
        "members": members,
        "members_map": maps,
    })
}

fn group_from_json(v: &Value) -> Result<ConsumerGroup, String> {
    let state_str = v
        .get("state")
        .and_then(|x| x.as_str())
        .unwrap_or("Empty")
        .to_lowercase();
    let state = match state_str.as_str() {
        "preparingrebalance" | "preparing_rebalance" => GroupState::preparing_rebalance,
        "completingrebalance" | "completing_rebalance" => GroupState::completing_rebalance,
        "stable" => GroupState::stable,
        "dead" => GroupState::dead,
        _ => GroupState::empty,
    };
    let members = v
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
                    metadata: arr_u8(m.get("metadata").unwrap_or(&Value::Null)),
                    assignment: arr_u8(m.get("assignment").unwrap_or(&Value::Null)),
                })
                .collect()
        })
        .unwrap_or_default();
    let mut members_map = HashMap::new();
    if let Some(obj) = v.get("members_map").and_then(|x| x.as_object()) {
        for (k, val) in obj {
            if let Some(n) = val.as_i64() {
                members_map.insert(k.clone(), n as isize);
            }
        }
    }
    Ok(ConsumerGroup {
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
    })
}

fn share_state_to_json(s: &SharePartitionState) -> Value {
    let record_states: Map<String, Value> = s
        .record_states
        .iter()
        .map(|(k, v)| (k.to_string(), json!(v)))
        .collect();
    let acquired: Map<String, Value> = s
        .acquired_records
        .iter()
        .map(|(k, a)| {
            (
                k.to_string(),
                json!({
                    "offset": a.offset,
                    "member_id": a.member_id,
                    "delivery_count": a.delivery_count,
                    "acquired_at": a.acquired_at,
                    "lock_expires_at": a.lock_expires_at,
                }),
            )
        })
        .collect();
    let delivery: Map<String, Value> = s
        .delivery_counts
        .iter()
        .map(|(k, v)| (k.to_string(), json!(v)))
        .collect();
    json!({
        "group_id": s.group_id,
        "topic_name": s.topic_name,
        "partition": s.partition,
        "start_offset": s.start_offset,
        "end_offset": s.end_offset,
        "record_states": record_states,
        "acquired_records": acquired,
        "delivery_counts": delivery,
        "total_acquired": s.total_acquired,
        "total_acknowledged": s.total_acknowledged,
        "total_released": s.total_released,
        "total_rejected": s.total_rejected,
    })
}

fn share_state_from_json(v: &Value) -> Result<SharePartitionState, String> {
    let mut record_states = HashMap::new();
    if let Some(obj) = v.get("record_states").and_then(|x| x.as_object()) {
        for (k, val) in obj {
            if let Ok(off) = k.parse::<i64>() {
                record_states.insert(off, val.as_u64().unwrap_or(0) as u8);
            }
        }
    }
    let mut acquired_records = HashMap::new();
    if let Some(obj) = v.get("acquired_records").and_then(|x| x.as_object()) {
        for (k, a) in obj {
            if let Ok(off) = k.parse::<i64>() {
                acquired_records.insert(
                    off,
                    AcquiredRecordState {
                        offset: a.get("offset").and_then(|x| x.as_i64()).unwrap_or(off),
                        member_id: a
                            .get("member_id")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        delivery_count: a
                            .get("delivery_count")
                            .and_then(|x| x.as_i64())
                            .unwrap_or(0) as i32,
                        acquired_at: a.get("acquired_at").and_then(|x| x.as_i64()).unwrap_or(0),
                        lock_expires_at: a
                            .get("lock_expires_at")
                            .and_then(|x| x.as_i64())
                            .unwrap_or(0),
                    },
                );
            }
        }
    }
    let mut delivery_counts = HashMap::new();
    if let Some(obj) = v.get("delivery_counts").and_then(|x| x.as_object()) {
        for (k, val) in obj {
            if let Ok(off) = k.parse::<i64>() {
                delivery_counts.insert(off, val.as_i64().unwrap_or(0) as i32);
            }
        }
    }
    Ok(SharePartitionState {
        group_id: v
            .get("group_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        topic_name: v
            .get("topic_name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        partition: v.get("partition").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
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
    })
}

impl TopicStoragePort for PluginStorageAdapter {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        let result = self.call(
            "create_topic",
            json!({"name": name, "partitions": partitions, "config": config_to_json(&config)}),
        )?;
        topic_from_json(&result)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        self.call("delete_topic", json!({"name": name})).map(|_| ())
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        let result = self.call("list_topics", json!({}))?;
        result
            .as_array()
            .map(|a| a.iter().map(topic_from_json).collect())
            .unwrap_or_else(|| Ok(Vec::new()))
    }
    fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        let result = self.call("get_topic", json!({"name": name}))?;
        topic_from_json(&result)
    }
    fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        let result = self.call("get_topic_by_id", json!({"topic_id": topic_id}))?;
        topic_from_json(&result)
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        self.call(
            "add_partitions",
            json!({"name": name, "new_count": new_count}),
        )
        .map(|_| ())
    }
}

impl RecordStoragePort for PluginStorageAdapter {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        required_acks: i16,
    ) -> Result<AppendResult, String> {
        let records_json: Vec<Value> = records.iter().map(record_to_json).collect();
        let result = self.call(
            "append",
            json!({
                "topic": topic,
                "partition": partition,
                "records": records_json,
                "required_acks": required_acks,
            }),
        )?;
        Ok(AppendResult {
            base_offset: result
                .get("base_offset")
                .and_then(|x| x.as_i64())
                .ok_or_else(|| "plugin append missing base_offset".to_string())?,
            log_append_time: result
                .get("log_append_time")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            log_start_offset: result
                .get("log_start_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            record_count: result
                .get("record_count")
                .and_then(|x| x.as_i64())
                .unwrap_or(0) as isize,
        })
    }
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<FetchResult, String> {
        let result = self.call(
            "fetch",
            json!({"topic": topic, "partition": partition, "offset": offset, "max_bytes": max_bytes}),
        )?;
        let records = result
            .get("records")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .map(record_from_json)
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();
        Ok(FetchResult {
            records,
            first_offset: result
                .get("first_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(offset),
            high_watermark: result
                .get("high_watermark")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            last_stable_offset: result
                .get("last_stable_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            log_start_offset: result
                .get("log_start_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
        })
    }
    fn delete_records(
        &mut self,
        topic: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        self.call(
            "delete_records",
            json!({"topic": topic, "partition": partition, "before_offset": before_offset}),
        )
        .map(|_| ())
    }
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<PartitionInfo, String> {
        let result = self.call(
            "get_partition_info",
            json!({"topic": topic, "partition": partition}),
        )?;
        Ok(PartitionInfo {
            topic: result
                .get("topic")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string(),
            partition: result
                .get("partition")
                .and_then(|x| x.as_i64())
                .unwrap_or(0) as isize,
            earliest_offset: result
                .get("earliest_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            latest_offset: result
                .get("latest_offset")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
            high_watermark: result
                .get("high_watermark")
                .and_then(|x| x.as_i64())
                .unwrap_or(0),
        })
    }
}

impl GroupStoragePort for PluginStorageAdapter {
    fn save_group(&mut self, group: ConsumerGroup) -> Result<(), String> {
        self.call("save_group", json!({"group": group_to_json(&group)}))
            .map(|_| ())
    }
    fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        let result = self.call("load_group", json!({"group_id": group_id}))?;
        if result.is_null() {
            return Err("group not found".to_string());
        }
        group_from_json(&result)
    }
    fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        self.call("delete_group", json!({"group_id": group_id}))
            .map(|_| ())
    }
    fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        let result = self.call("list_groups", json!({}))?;
        Ok(result
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|g| GroupInfo {
                        group_id: g
                            .get("group_id")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        protocol_type: g
                            .get("protocol_type")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        state: g
                            .get("state")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }
}

impl OffsetStoragePort for PluginStorageAdapter {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        let list: Vec<Value> = offsets
            .iter()
            .map(|o| {
                json!({
                    "topic": o.topic,
                    "partition": o.partition,
                    "offset": o.offset,
                    "leader_epoch": o.leader_epoch,
                    "metadata": o.metadata,
                })
            })
            .collect();
        self.call(
            "commit_offsets",
            json!({"group_id": group_id, "offsets": list}),
        )
        .map(|_| ())
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<OffsetFetchResult>, String> {
        let list: Vec<Value> = partitions
            .iter()
            .map(|p| json!({"topic": p.topic, "partition": p.partition}))
            .collect();
        let result = self.call(
            "fetch_offsets",
            json!({"group_id": group_id, "partitions": list}),
        )?;
        Ok(result
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|r| OffsetFetchResult {
                        topic: r
                            .get("topic")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        partition: r.get("partition").and_then(|x| x.as_i64()).unwrap_or(0)
                            as isize,
                        offset: r.get("offset").and_then(|x| x.as_i64()).unwrap_or(-1),
                        metadata: r
                            .get("metadata")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        error_code: r.get("error_code").and_then(|x| x.as_i64()).unwrap_or(0)
                            as i16,
                    })
                    .collect()
            })
            .unwrap_or_default())
    }
    fn list_group_offsets(&mut self, group_id: String) -> Vec<(String, i32, i64)> {
        match self.call("list_group_offsets", json!({"group_id": group_id})) {
            Ok(result) => result
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|r| {
                            (
                                r.get("topic")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_string(),
                                r.get("partition").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
                                r.get("offset").and_then(|x| x.as_i64()).unwrap_or(-1),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        }
    }
}

impl SharePartitionPort for PluginStorageAdapter {
    fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        self.call(
            "save_share_partition_state",
            json!({"state": share_state_to_json(&state)}),
        )
        .map(|_| ())
    }
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartitionState> {
        let result = self
            .call(
                "load_share_partition_state",
                json!({"group_id": group_id, "topic_name": topic_name, "partition": partition}),
            )
            .ok()?;
        if result.is_null() {
            None
        } else {
            share_state_from_json(&result).ok()
        }
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        self.call(
            "delete_share_partition_state",
            json!({"group_id": group_id, "topic_name": topic_name, "partition": partition}),
        )
        .map(|_| ())
    }
    fn load_all_share_partition_states(&mut self, group_id: String) -> Vec<SharePartitionState> {
        match self.call(
            "load_all_share_partition_states",
            json!({"group_id": group_id}),
        ) {
            Ok(result) => result
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| share_state_from_json(v).ok())
                        .collect()
                })
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        }
    }
}

impl StorageHealthPort for PluginStorageAdapter {
    fn health_check(&mut self) -> Result<HealthStatus, String> {
        let result = self.call("health_check", json!({}))?;
        match result
            .as_str()
            .unwrap_or("unhealthy")
            .to_lowercase()
            .as_str()
        {
            "healthy" => Ok(HealthStatus::healthy),
            "degraded" => Ok(HealthStatus::degraded),
            _ => Ok(HealthStatus::unhealthy),
        }
    }
    fn get_storage_capability(&mut self) -> StorageCapability {
        let result = self
            .call("get_storage_capability", json!({}))
            .unwrap_or(Value::Null);
        StorageCapability {
            name: result
                .get("name")
                .and_then(|x| x.as_str())
                .unwrap_or("plugin")
                .to_string(),
            supports_multi_broker: result
                .get("supports_multi_broker")
                .and_then(|x| x.as_bool())
                .unwrap_or(false),
            supports_transactions: result
                .get("supports_transactions")
                .and_then(|x| x.as_bool())
                .unwrap_or(false),
            supports_compaction: result
                .get("supports_compaction")
                .and_then(|x| x.as_bool())
                .unwrap_or(false),
            is_persistent: result
                .get("is_persistent")
                .and_then(|x| x.as_bool())
                .unwrap_or(false),
            is_distributed: result
                .get("is_distributed")
                .and_then(|x| x.as_bool())
                .unwrap_or(false),
        }
    }
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        None
    }
}

impl StoragePort for PluginStorageAdapter {}

#[allow(dead_code)]
fn _unused_types(_: SaslMechanism, _: ScramCredentials, _: User) {}
