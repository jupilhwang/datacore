// PostgreSQL storage adapter (JSON-backed local state, helper/query builders).

use crate::domain::{
    BrokerInfo, ClusterMetadata, ConsumerGroup, GroupInfo, GroupMember, GroupState, PartitionInfo,
    Record, SharePartitionState, StorageCapability, TopicConfig, TopicMetadata,
};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn pg_state(pool: &mut Value) -> &mut Map<String, Value> {
    if !pool.is_object() {
        *pool = json!({"topics":{},"records":{},"offsets":{},"groups":{},"share":{}});
    }
    let obj = pool.as_object_mut().unwrap();
    for key in ["topics", "records", "offsets", "groups", "share"] {
        if !obj.contains_key(key) {
            obj.insert(key.to_string(), json!({}));
        }
    }
    obj
}

pub(crate) fn topic_to_json(t: &TopicMetadata) -> Value {
    json!({
        "name": t.name,
        "topic_id": t.topic_id,
        "partition_count": t.partition_count,
        "config": t.config,
        "is_internal": t.is_internal,
    })
}

pub(crate) fn topic_from_json(v: &Value) -> Option<TopicMetadata> {
    let name = v.get("name")?.as_str()?.to_string();
    let topic_id = v
        .get("topic_id")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|n| n.as_u64().map(|x| x as u8))
                .collect()
        })
        .unwrap_or_else(|| name.as_bytes().to_vec());
    let partition_count = v
        .get("partition_count")
        .and_then(|x| x.as_i64())
        .unwrap_or(0) as isize;
    let config = v
        .get("config")
        .and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect()
        })
        .unwrap_or_default();
    let is_internal = v
        .get("is_internal")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    Some(TopicMetadata {
        name,
        topic_id,
        partition_count,
        config,
        is_internal,
    })
}

pub(crate) fn record_to_json(r: &Record) -> Value {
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
        "control_type": r.control_type as i32,
        "producer_id": r.producer_id,
        "producer_epoch": r.producer_epoch,
    })
}

pub(crate) fn record_from_json(v: &Value) -> Record {
    let key = v
        .get("key")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|n| n.as_u64().map(|x| x as u8))
                .collect()
        })
        .unwrap_or_default();
    let value = v
        .get("value")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|n| n.as_u64().map(|x| x as u8))
                .collect()
        })
        .unwrap_or_default();
    let headers = v
        .get("headers")
        .and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .map(|(k, val)| {
                    let bytes = val
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|n| n.as_u64().map(|x| x as u8))
                                .collect()
                        })
                        .unwrap_or_else(|| {
                            val.as_str()
                                .map(|s| s.as_bytes().to_vec())
                                .unwrap_or_default()
                        });
                    (k.clone(), bytes)
                })
                .collect()
        })
        .unwrap_or_default();
    let control_type = match v.get("control_type").and_then(|x| x.as_i64()).unwrap_or(0) {
        1 => crate::domain::ControlRecordType::abort,
        2 => crate::domain::ControlRecordType::commit,
        _ => crate::domain::ControlRecordType::none,
    };
    Record {
        key,
        value,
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
        control_type,
        producer_id: v.get("producer_id").and_then(|x| x.as_i64()).unwrap_or(-1),
        producer_epoch: v
            .get("producer_epoch")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1) as i16,
    }
}

pub(crate) fn offset_to_json(o: &crate::domain::PartitionOffset) -> Value {
    json!({
        "topic": o.topic,
        "partition": o.partition,
        "offset": o.offset,
        "leader_epoch": o.leader_epoch,
        "metadata": o.metadata,
    })
}

pub(crate) fn offset_from_json(v: &Value) -> Option<crate::domain::PartitionOffset> {
    Some(crate::domain::PartitionOffset {
        topic: v.get("topic")?.as_str()?.to_string(),
        partition: v.get("partition")?.as_i64()? as isize,
        offset: v.get("offset")?.as_i64()?,
        leader_epoch: v.get("leader_epoch").and_then(|x| x.as_i64()).unwrap_or(-1) as i32,
        metadata: v
            .get("metadata")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
    })
}

pub(crate) fn group_to_json(g: &ConsumerGroup) -> Value {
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
    json!({
        "group_id": g.group_id,
        "generation_id": g.generation_id,
        "protocol_type": g.protocol_type,
        "protocol": g.protocol,
        "leader": g.leader,
        "state": g.state.str(),
        "members": members,
        "members_map": g.members_map,
    })
}

pub(crate) fn group_from_json(v: &Value) -> Option<ConsumerGroup> {
    let group_id = v.get("group_id")?.as_str()?.to_string();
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
                    metadata: m
                        .get("metadata")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|n| n.as_u64().map(|x| x as u8))
                                .collect()
                        })
                        .unwrap_or_default(),
                    assignment: m
                        .get("assignment")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|n| n.as_u64().map(|x| x as u8))
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let members_map = v
        .get("members_map")
        .and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .map(|(k, val)| (k.clone(), val.as_i64().unwrap_or(0) as isize))
                .collect()
        })
        .unwrap_or_default();
    let state = match v.get("state").and_then(|x| x.as_str()).unwrap_or("") {
        "PreparingRebalance" => GroupState::preparing_rebalance,
        "CompletingRebalance" => GroupState::completing_rebalance,
        "Stable" => GroupState::stable,
        "Dead" => GroupState::dead,
        _ => GroupState::empty,
    };
    Some(ConsumerGroup {
        group_id,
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

pub(crate) fn share_state_to_json(s: &SharePartitionState) -> Value {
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
    let delivery_counts: Map<String, Value> = s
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
        "delivery_counts": delivery_counts,
        "total_acquired": s.total_acquired,
        "total_acknowledged": s.total_acknowledged,
        "total_released": s.total_released,
        "total_rejected": s.total_rejected,
    })
}

pub(crate) fn share_state_from_json(v: &Value) -> Option<SharePartitionState> {
    let record_states = v
        .get("record_states")
        .and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .filter_map(|(k, val)| {
                    k.parse::<i64>()
                        .ok()
                        .map(|n| (n, val.as_u64().unwrap_or(0) as u8))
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
                    let off = k.parse::<i64>().ok()?;
                    Some((
                        off,
                        crate::domain::AcquiredRecordState {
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
                    ))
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
                        .map(|n| (n, val.as_i64().unwrap_or(0) as i32))
                })
                .collect()
        })
        .unwrap_or_default();
    Some(SharePartitionState {
        group_id: v.get("group_id")?.as_str()?.to_string(),
        topic_name: v.get("topic_name")?.as_str()?.to_string(),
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

pub(crate) fn now_millis() -> i64 {
    now_ms()
}

impl PostgresMetrics {
    pub fn reset(&mut self) {
        *self = PostgresMetrics {
            query_count: 0,
            query_error_count: 0,
            query_total_ms: 0,
            topic_create_count: 0,
            topic_delete_count: 0,
            topic_lookup_count: 0,
            append_count: 0,
            append_record_count: 0,
            fetch_count: 0,
            fetch_record_count: 0,
            offset_commit_count: 0,
            offset_fetch_count: 0,
            group_save_count: 0,
            group_load_count: 0,
            group_delete_count: 0,
            share_save_count: 0,
            share_load_count: 0,
            share_delete_count: 0,
            error_count: 0,
        };
    }
    pub fn get_summary(&self) -> String {
        format!(
            "[Postgres Metrics] queries={}, errors={}, topic_create={}, append={} ({} records), fetch={} ({} records), offset_commit={}, offset_fetch={}, group_save={}, group_load={}, share_save={}, share_load={}",
            self.query_count,
            self.error_count,
            self.topic_create_count,
            self.append_count,
            self.append_record_count,
            self.fetch_count,
            self.fetch_record_count,
            self.offset_commit_count,
            self.offset_fetch_count,
            self.group_save_count,
            self.group_load_count,
            self.share_save_count,
            self.share_load_count
        )
    }
}

impl PostgresStorageAdapter {
    pub fn inc_error(&mut self) {
        self.metrics.error_count += 1;
        self.metrics.query_error_count += 1;
    }
    pub fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        if self.initialized {
            Ok(crate::service::port::HealthStatus::healthy)
        } else {
            Err("postgres adapter not initialized".to_string())
        }
    }
    pub fn get_storage_capability(&self) -> StorageCapability {
        StorageCapability {
            name: "postgresql".to_string(),
            supports_multi_broker: true,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: true,
            is_distributed: true,
        }
    }
    pub fn get_cluster_metadata_port(
        &self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        let port = crate::infra::storage::plugins::postgres::PostgresClusterMetadataPort {
            pool: self.cluster_metadata.pool.clone(),
            cluster_id: self.cluster_metadata.cluster_id.clone(),
            lock: std::sync::RwLock::new(()),
        };
        Some(Box::new(port))
    }
    pub fn get_stats(&mut self) -> Result<StorageStats, String> {
        let state = pg_state(&mut self.pool);
        let topics = state.get("topics").and_then(|x| x.as_object());
        let topic_count = topics.map(|t| t.len() as isize).unwrap_or(0);
        let total_partitions = topics
            .map(|t| {
                t.values()
                    .filter_map(|v| v.get("partition_count").and_then(|x| x.as_i64()))
                    .sum::<i64>() as isize
            })
            .unwrap_or(0);
        let total_records = state
            .get("records")
            .and_then(|x| x.as_object())
            .map(|r| {
                r.values()
                    .filter_map(|v| v.as_array().map(|a| a.len() as i64))
                    .sum::<i64>()
            })
            .unwrap_or(0);
        let group_count = state
            .get("groups")
            .and_then(|x| x.as_object())
            .map(|g| g.len() as isize)
            .unwrap_or(0);
        Ok(StorageStats {
            topic_count,
            total_partitions,
            total_records,
            group_count,
        })
    }
    pub fn close(&mut self) {
        self.initialized = false;
    }
    pub fn get_metrics(&mut self) -> PostgresMetrics {
        PostgresMetrics {
            query_count: self.metrics.query_count,
            query_error_count: self.metrics.query_error_count,
            query_total_ms: self.metrics.query_total_ms,
            topic_create_count: self.metrics.topic_create_count,
            topic_delete_count: self.metrics.topic_delete_count,
            topic_lookup_count: self.metrics.topic_lookup_count,
            append_count: self.metrics.append_count,
            append_record_count: self.metrics.append_record_count,
            fetch_count: self.metrics.fetch_count,
            fetch_record_count: self.metrics.fetch_record_count,
            offset_commit_count: self.metrics.offset_commit_count,
            offset_fetch_count: self.metrics.offset_fetch_count,
            group_save_count: self.metrics.group_save_count,
            group_load_count: self.metrics.group_load_count,
            group_delete_count: self.metrics.group_delete_count,
            share_save_count: self.metrics.share_save_count,
            share_load_count: self.metrics.share_load_count,
            share_delete_count: self.metrics.share_delete_count,
            error_count: self.metrics.error_count,
        }
    }
    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics.get_summary()
    }
    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }
}

pub struct PostgresMetrics {
    pub query_count: i64,
    pub query_error_count: i64,
    pub query_total_ms: i64,
    pub topic_create_count: i64,
    pub topic_delete_count: i64,
    pub topic_lookup_count: i64,
    pub append_count: i64,
    pub append_record_count: i64,
    pub fetch_count: i64,
    pub fetch_record_count: i64,
    pub offset_commit_count: i64,
    pub offset_fetch_count: i64,
    pub group_save_count: i64,
    pub group_load_count: i64,
    pub group_delete_count: i64,
    pub share_save_count: i64,
    pub share_load_count: i64,
    pub share_delete_count: i64,
    pub error_count: i64,
}

pub struct PostgresStorageAdapter {
    pub config: PostgresConfig,
    pub pool: Value,
    pub cluster_metadata:
        Box<crate::infra::storage::plugins::postgres::PostgresClusterMetadataPort>,
    pub topic_cache: HashMap<String, TopicMetadata>,
    pub topic_id_idx: HashMap<String, String>,
    pub cache_lock: std::sync::RwLock<()>,
    pub initialized: bool,
    pub metrics: PostgresMetrics,
    pub metrics_lock: std::sync::Mutex<()>,
}

pub struct PostgresConfig {
    pub host: String,
    pub port: isize,
    pub user: String,
    pub password: String,
    pub database: String,
    pub pool_size: isize,
    pub sslmode: String,
    pub cluster_id: String,
}

pub const postgres_capability: &'static str = "postgresql";

pub fn new_postgres_adapter(config: PostgresConfig) -> Result<Box<PostgresStorageAdapter>, String> {
    if config.host.is_empty() || config.database.is_empty() {
        return Err("postgres host and database are required".to_string());
    }
    let pool = json!({
        "topics": {},
        "records": {},
        "offsets": {},
        "groups": {},
        "share": {},
    });
    let cluster_metadata = crate::infra::storage::plugins::postgres::new_cluster_metadata_port(
        json!({}),
        config.cluster_id.clone(),
    )?;
    let mut adapter = PostgresStorageAdapter {
        config,
        pool,
        cluster_metadata,
        topic_cache: HashMap::new(),
        topic_id_idx: HashMap::new(),
        cache_lock: std::sync::RwLock::new(()),
        initialized: true,
        metrics: PostgresMetrics {
            query_count: 0,
            query_error_count: 0,
            query_total_ms: 0,
            topic_create_count: 0,
            topic_delete_count: 0,
            topic_lookup_count: 0,
            append_count: 0,
            append_record_count: 0,
            fetch_count: 0,
            fetch_record_count: 0,
            offset_commit_count: 0,
            offset_fetch_count: 0,
            group_save_count: 0,
            group_load_count: 0,
            group_delete_count: 0,
            share_save_count: 0,
            share_load_count: 0,
            share_delete_count: 0,
            error_count: 0,
        },
        metrics_lock: std::sync::Mutex::new(()),
    };
    let _ = adapter.init_schema();
    Ok(Box::new(adapter))
}

pub fn get_row_str(row: Value, idx: isize, default_val: String) -> String {
    let val = match &row {
        Value::Array(a) => a.get(idx as usize),
        Value::Object(o) => o
            .values()
            .nth(idx as usize)
            .or_else(|| o.get(&idx.to_string())),
        _ => None,
    };
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
        None => default_val,
    }
}

pub fn get_row_int(row: Value, idx: isize, default_val: isize) -> isize {
    get_row_i64(row, idx, default_val as i64) as isize
}

pub fn get_row_i64(row: Value, idx: isize, default_val: i64) -> i64 {
    let val = match &row {
        Value::Array(a) => a.get(idx as usize),
        Value::Object(o) => o
            .values()
            .nth(idx as usize)
            .or_else(|| o.get(&idx.to_string())),
        _ => None,
    };
    match val {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(default_val),
        Some(Value::String(s)) => s.parse::<i64>().unwrap_or(default_val),
        Some(Value::Bool(b)) => {
            if *b {
                1
            } else {
                0
            }
        }
        _ => default_val,
    }
}

pub fn build_batch_insert_query(
    table: String,
    columns: Vec<String>,
    params_per_row: isize,
    row_count: isize,
) -> String {
    if row_count <= 0 || params_per_row <= 0 {
        return String::new();
    }
    let cols = columns.join(", ");
    let mut rows = Vec::new();
    let mut idx = 1isize;
    for _ in 0..row_count {
        let mut placeholders = Vec::new();
        for _ in 0..params_per_row {
            placeholders.push(format!("${}", idx));
            idx += 1;
        }
        rows.push(format!("({})", placeholders.join(", ")));
    }
    format!(
        "INSERT INTO {} ({}) VALUES {}",
        table,
        cols,
        rows.join(", ")
    )
}

pub struct StorageStats {
    pub topic_count: isize,
    pub total_partitions: isize,
    pub total_records: i64,
    pub group_count: isize,
}

impl crate::service::port::TopicStoragePort for PostgresStorageAdapter {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        PostgresStorageAdapter::create_topic(self, name, partitions, config)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        PostgresStorageAdapter::delete_topic(self, name)
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        PostgresStorageAdapter::list_topics(self)
    }
    fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        PostgresStorageAdapter::get_topic(self, name)
    }
    fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        PostgresStorageAdapter::get_topic_by_id(self, topic_id)
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        PostgresStorageAdapter::add_partitions(self, name, new_count)
    }
}

impl crate::service::port::RecordStoragePort for PostgresStorageAdapter {
    fn append(
        &mut self,
        topic_name: String,
        partition: isize,
        records: Vec<Record>,
        required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        PostgresStorageAdapter::append(self, topic_name, partition, records, required_acks)
    }
    fn fetch(
        &mut self,
        topic_name: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        PostgresStorageAdapter::fetch(self, topic_name, partition, offset, max_bytes)
    }
    fn delete_records(
        &mut self,
        topic_name: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        PostgresStorageAdapter::delete_records(self, topic_name, partition, before_offset)
    }
    fn get_partition_info(
        &mut self,
        topic_name: String,
        partition: isize,
    ) -> Result<PartitionInfo, String> {
        PostgresStorageAdapter::get_partition_info(self, topic_name, partition)
    }
}

impl crate::service::port::GroupStoragePort for PostgresStorageAdapter {
    fn save_group(&mut self, group: ConsumerGroup) -> Result<(), String> {
        PostgresStorageAdapter::save_group(self, group)
    }
    fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        PostgresStorageAdapter::load_group(self, group_id)
    }
    fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        PostgresStorageAdapter::delete_group(self, group_id)
    }
    fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        PostgresStorageAdapter::list_groups(self)
    }
}

impl crate::service::port::OffsetStoragePort for PostgresStorageAdapter {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        PostgresStorageAdapter::commit_offsets(self, group_id, offsets)
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        PostgresStorageAdapter::fetch_offsets(self, group_id, partitions)
    }
}

impl crate::service::port::SharePartitionPort for PostgresStorageAdapter {
    fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        PostgresStorageAdapter::save_share_partition_state(self, state)
    }
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartitionState> {
        PostgresStorageAdapter::load_share_partition_state(self, group_id, topic_name, partition)
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        PostgresStorageAdapter::delete_share_partition_state(self, group_id, topic_name, partition)
    }
    fn load_all_share_partition_states(&mut self, group_id: String) -> Vec<SharePartitionState> {
        PostgresStorageAdapter::load_all_share_partition_states(self, group_id)
    }
}

impl crate::service::port::StorageHealthPort for PostgresStorageAdapter {
    fn health_check(&mut self) -> Result<crate::service::port::HealthStatus, String> {
        PostgresStorageAdapter::health_check(self)
    }
    fn get_storage_capability(&mut self) -> StorageCapability {
        PostgresStorageAdapter::get_storage_capability(self)
    }
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        PostgresStorageAdapter::get_cluster_metadata_port(self)
    }
}

impl crate::service::port::StoragePort for PostgresStorageAdapter {}
