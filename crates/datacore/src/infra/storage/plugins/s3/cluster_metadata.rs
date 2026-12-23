// S3-backed cluster metadata adapter (brokers, assignments, locks).

use crate::domain::{
    BrokerEndpoint, BrokerHeartbeat, BrokerInfo, BrokerStatus, ClusterMetadata,
    PartitionAssignment, StorageCapability,
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn now_ms_cm() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn broker_status_str(s: BrokerStatus) -> &'static str {
    match s {
        BrokerStatus::starting => "starting",
        BrokerStatus::active => "active",
        BrokerStatus::draining => "draining",
        BrokerStatus::shutdown => "shutdown",
        BrokerStatus::dead => "dead",
    }
}

fn broker_status_from_str(s: &str) -> BrokerStatus {
    match s {
        "starting" => BrokerStatus::starting,
        "active" => BrokerStatus::active,
        "draining" => BrokerStatus::draining,
        "shutdown" => BrokerStatus::shutdown,
        "dead" => BrokerStatus::dead,
        _ => BrokerStatus::starting,
    }
}

fn broker_to_json(b: &BrokerInfo) -> Value {
    json!({
        "broker_id": b.broker_id,
        "host": b.host,
        "port": b.port,
        "rack": b.rack,
        "security_protocol": b.security_protocol,
        "endpoints": b.endpoints.iter().map(|e| json!({
            "name": e.name, "host": e.host, "port": e.port, "security_protocol": e.security_protocol
        })).collect::<Vec<_>>(),
        "status": broker_status_str(b.status),
        "registered_at": b.registered_at,
        "last_heartbeat": b.last_heartbeat,
        "version": b.version,
        "features": b.features,
    })
}

fn broker_from_json(v: &Value) -> BrokerInfo {
    BrokerInfo {
        broker_id: v.get("broker_id").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
        host: v
            .get("host")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        port: v.get("port").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
        rack: v
            .get("rack")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        security_protocol: v
            .get("security_protocol")
            .and_then(|x| x.as_str())
            .unwrap_or("PLAINTEXT")
            .to_string(),
        endpoints: v
            .get("endpoints")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .map(|e| BrokerEndpoint {
                        name: e
                            .get("name")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        host: e
                            .get("host")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        port: e.get("port").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
                        security_protocol: e
                            .get("security_protocol")
                            .and_then(|x| x.as_str())
                            .unwrap_or("PLAINTEXT")
                            .to_string(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        status: broker_status_from_str(
            v.get("status")
                .and_then(|x| x.as_str())
                .unwrap_or("starting"),
        ),
        registered_at: v.get("registered_at").and_then(|x| x.as_i64()).unwrap_or(0),
        last_heartbeat: v
            .get("last_heartbeat")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        version: v
            .get("version")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        features: v
            .get("features")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

fn assignment_to_json(a: &PartitionAssignment) -> Value {
    json!({
        "topic_name": a.topic_name,
        "topic_id": a.topic_id,
        "partition": a.partition,
        "preferred_broker": a.preferred_broker,
        "replica_brokers": a.replica_brokers,
        "isr_brokers": a.isr_brokers,
        "partition_epoch": a.partition_epoch,
        "assigned_at": a.assigned_at,
        "reassigned_at": a.reassigned_at,
    })
}

fn assignment_from_json(v: &Value) -> PartitionAssignment {
    PartitionAssignment {
        topic_name: v
            .get("topic_name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        topic_id: v
            .get("topic_id")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_u64().map(|n| n as u8))
                    .collect()
            })
            .unwrap_or_default(),
        partition: v.get("partition").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
        preferred_broker: v
            .get("preferred_broker")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1) as i32,
        replica_brokers: v
            .get("replica_brokers")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_i64().map(|n| n as i32))
                    .collect()
            })
            .unwrap_or_default(),
        isr_brokers: v
            .get("isr_brokers")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_i64().map(|n| n as i32))
                    .collect()
            })
            .unwrap_or_default(),
        partition_epoch: v
            .get("partition_epoch")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as i32,
        assigned_at: v.get("assigned_at").and_then(|x| x.as_i64()).unwrap_or(0),
        reassigned_at: v.get("reassigned_at").and_then(|x| x.as_i64()).unwrap_or(0),
    }
}

fn make_etag(data: &[u8]) -> String {
    let mut h: u64 = 1469598103934665603;
    for b in data {
        h ^= *b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    format!("{:016x}", h)
}

impl S3ClusterMetadataAdapter {
    fn put_raw(&mut self, key: String, data: Vec<u8>) -> String {
        let etag = make_etag(&data);
        self.adapter.object_store.insert(key.clone(), data);
        self.adapter.object_etags.insert(key.clone(), etag.clone());
        self.adapter.object_last_modified.insert(key, now_ms_cm());
        etag
    }
    fn get_raw(&mut self, key: &str) -> Option<(Vec<u8>, String)> {
        let data = self.adapter.object_store.get(key)?.clone();
        let etag = self
            .adapter
            .object_etags
            .get(key)
            .cloned()
            .unwrap_or_default();
        Some((data, etag))
    }

    pub fn register_broker(&mut self, mut info: BrokerInfo) -> Result<BrokerInfo, String> {
        let now = now_ms_cm();
        info.registered_at = if info.registered_at == 0 {
            now
        } else {
            info.registered_at
        };
        info.last_heartbeat = now;
        if info.status == BrokerStatus::starting {
            info.status = BrokerStatus::active;
        }
        let key = self.broker_key(info.broker_id);
        let data = broker_to_json(&info).to_string().into_bytes();
        self.put_raw(key, data);
        Ok(info)
    }
    pub fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        let key = self.broker_key(broker_id);
        self.adapter.object_store.remove(&key);
        self.adapter.object_etags.remove(&key);
        Ok(())
    }
    pub fn update_broker_heartbeat(&mut self, heartbeat: BrokerHeartbeat) -> Result<(), String> {
        let key = self.broker_key(heartbeat.broker_id);
        let mut info = if let Some((data, _)) = self.get_raw(&key) {
            serde_json::from_slice::<Value>(&data)
                .map(|v| broker_from_json(&v))
                .unwrap_or_else(|_| BrokerInfo {
                    broker_id: heartbeat.broker_id,
                    host: String::new(),
                    port: 0,
                    rack: String::new(),
                    security_protocol: "PLAINTEXT".to_string(),
                    endpoints: Vec::new(),
                    status: BrokerStatus::active,
                    registered_at: 0,
                    last_heartbeat: heartbeat.timestamp,
                    version: String::new(),
                    features: Vec::new(),
                })
        } else {
            BrokerInfo {
                broker_id: heartbeat.broker_id,
                host: String::new(),
                port: 0,
                rack: String::new(),
                security_protocol: "PLAINTEXT".to_string(),
                endpoints: Vec::new(),
                status: BrokerStatus::active,
                registered_at: heartbeat.timestamp,
                last_heartbeat: heartbeat.timestamp,
                version: String::new(),
                features: Vec::new(),
            }
        };
        info.last_heartbeat = heartbeat.timestamp;
        if heartbeat.wants_shutdown {
            info.status = BrokerStatus::shutdown;
        }
        let data = broker_to_json(&info).to_string().into_bytes();
        self.put_raw(key, data);
        Ok(())
    }
    pub fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        let key = self.broker_key(broker_id);
        let (data, _) = self
            .get_raw(&key)
            .ok_or_else(|| format!("broker {} not found", broker_id))?;
        let v: Value = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        Ok(broker_from_json(&v))
    }
    pub fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let prefix = self.brokers_prefix();
        let keys: Vec<String> = self
            .adapter
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        let mut list = Vec::new();
        for key in keys {
            if let Some((data, _)) = self.get_raw(&key) {
                if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                    list.push(broker_from_json(&v));
                }
            }
        }
        list.sort_by_key(|b| b.broker_id);
        Ok(list)
    }
    pub fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let mut list = self.list_brokers()?;
        list.retain(|b| b.status == BrokerStatus::active);
        Ok(list)
    }
    pub fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        let key = self.cluster_metadata_key();
        if let Some((data, _)) = self.get_raw(&key) {
            if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                let brokers = self.list_brokers().unwrap_or_default();
                return Ok(ClusterMetadata {
                    cluster_id: v
                        .get("cluster_id")
                        .and_then(|x| x.as_str())
                        .unwrap_or(&self.adapter.config.cluster_id)
                        .to_string(),
                    controller_id: v
                        .get("controller_id")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(-1) as i32,
                    brokers,
                    metadata_version: v
                        .get("metadata_version")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(1),
                    updated_at: v
                        .get("updated_at")
                        .and_then(|x| x.as_i64())
                        .unwrap_or(now_ms_cm()),
                });
            }
        }
        let mut meta = crate::domain::new_cluster_metadata(self.adapter.config.cluster_id.clone());
        meta.brokers = self.list_brokers().unwrap_or_default();
        meta.metadata_version = 1;
        Ok(meta)
    }
    pub fn update_cluster_metadata(&mut self, metadata: ClusterMetadata) -> Result<(), String> {
        let key = self.cluster_metadata_key();
        let v = json!({
            "cluster_id": metadata.cluster_id,
            "controller_id": metadata.controller_id,
            "metadata_version": metadata.metadata_version.max(1),
            "updated_at": now_ms_cm(),
        });
        self.put_raw(key, v.to_string().into_bytes());
        Ok(())
    }
    pub fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        let key = self.partition_assignment_key(topic_name, partition);
        let (data, _) = self
            .get_raw(&key)
            .ok_or_else(|| "assignment not found".to_string())?;
        let v: Value = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        Ok(assignment_from_json(&v))
    }
    pub fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        let prefix = self.partition_assignments_prefix(topic_name);
        let keys: Vec<String> = self
            .adapter
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        let mut list = Vec::new();
        for key in keys {
            if let Some((data, _)) = self.get_raw(&key) {
                if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                    list.push(assignment_from_json(&v));
                }
            }
        }
        list.sort_by_key(|a| a.partition);
        Ok(list)
    }
    pub fn list_all_partition_assignments(&mut self) -> Result<Vec<PartitionAssignment>, String> {
        let prefix = self.all_assignments_prefix();
        let keys: Vec<String> = self
            .adapter
            .object_store
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        let mut list = Vec::new();
        for key in keys {
            if let Some((data, _)) = self.get_raw(&key) {
                if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                    list.push(assignment_from_json(&v));
                }
            }
        }
        Ok(list)
    }
    pub fn update_partition_assignment(
        &mut self,
        assignment: PartitionAssignment,
    ) -> Result<(), String> {
        let key =
            self.partition_assignment_key(assignment.topic_name.clone(), assignment.partition);
        let data = assignment_to_json(&assignment).to_string().into_bytes();
        self.put_raw(key, data);
        Ok(())
    }
    pub fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        let key = self.lock_key(lock_name.clone());
        let now = now_ms_cm();
        if let Some((data, _)) = self.get_raw(&key) {
            if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                let holder = v.get("holder_id").and_then(|x| x.as_str()).unwrap_or("");
                let expires_at = v.get("expires_at").and_then(|x| x.as_i64()).unwrap_or(0);
                if expires_at > now && holder != holder_id {
                    return Ok(false);
                }
            }
        }
        let lock = LockInfo {
            lock_name,
            holder_id,
            expires_at: now + ttl_ms.max(0),
            acquired_at: now,
        };
        let data = serde_json::to_vec(&json!({
            "lock_name": lock.lock_name, "holder_id": lock.holder_id,
            "expires_at": lock.expires_at, "acquired_at": lock.acquired_at
        }))
        .unwrap_or_default();
        self.put_raw(key, data);
        Ok(true)
    }
    pub fn create_lock_with_cas(
        &mut self,
        key: String,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
        etag: String,
    ) -> Result<bool, String> {
        if let Some((_, current_etag)) = self.get_raw(&key) {
            if !etag.is_empty() && current_etag != etag {
                return Ok(false);
            }
            if etag.is_empty() {
                return Ok(false);
            }
        }
        let now = now_ms_cm();
        let data = serde_json::to_vec(&json!({
            "lock_name": lock_name, "holder_id": holder_id,
            "expires_at": now + ttl_ms.max(0), "acquired_at": now
        }))
        .unwrap_or_default();
        self.put_raw(key, data);
        Ok(true)
    }
    pub fn create_new_lock(
        &mut self,
        key: String,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        if self.adapter.object_store.contains_key(&key) {
            return Ok(false);
        }
        let now = now_ms_cm();
        let data = serde_json::to_vec(&json!({
            "lock_name": lock_name, "holder_id": holder_id,
            "expires_at": now + ttl_ms.max(0), "acquired_at": now
        }))
        .unwrap_or_default();
        self.put_raw(key, data);
        Ok(true)
    }
    pub fn encode_lock(&self, lock_name: String, holder_id: String, ttl_ms: i64) -> Vec<u8> {
        let now = now_ms_cm();
        serde_json::to_vec(&json!({
            "lock_name": lock_name, "holder_id": holder_id,
            "expires_at": now + ttl_ms.max(0), "acquired_at": now
        }))
        .unwrap_or_default()
    }
    pub fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        let key = self.lock_key(lock_name);
        if let Some((data, _)) = self.get_raw(&key) {
            if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                if v.get("holder_id").and_then(|x| x.as_str()) == Some(holder_id.as_str()) {
                    self.adapter.object_store.remove(&key);
                    self.adapter.object_etags.remove(&key);
                }
            }
        }
        Ok(())
    }
    pub fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        let key = self.lock_key(lock_name.clone());
        let Some((data, _)) = self.get_raw(&key) else {
            return Ok(false);
        };
        let Ok(mut v) = serde_json::from_slice::<Value>(&data) else {
            return Ok(false);
        };
        if v.get("holder_id").and_then(|x| x.as_str()) != Some(holder_id.as_str()) {
            return Ok(false);
        }
        let now = now_ms_cm();
        v["expires_at"] = json!(now + ttl_ms.max(0));
        self.put_raw(key, v.to_string().into_bytes());
        Ok(true)
    }
    pub fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        if let Ok(mut b) = self.get_broker(broker_id) {
            b.status = BrokerStatus::dead;
            let key = self.broker_key(broker_id);
            let data = broker_to_json(&b).to_string().into_bytes();
            self.put_raw(key, data);
        }
        Ok(())
    }
    pub fn get_capability(&self) -> StorageCapability {
        self.adapter.get_storage_capability()
    }
    pub fn ensure_adapter_config(&mut self) {
        if self.adapter.config.bucket_name.is_empty() {
            self.adapter.config.bucket_name = "datacore".to_string();
        }
    }
    pub fn broker_key(&self, broker_id: i32) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/brokers/{}.json",
            self.adapter.config.cluster_id, broker_id
        ))
    }
    pub fn brokers_prefix(&self) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/brokers/",
            self.adapter.config.cluster_id
        ))
    }
    pub fn cluster_metadata_key(&self) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/metadata.json",
            self.adapter.config.cluster_id
        ))
    }
    pub fn partition_assignment_key(&self, topic_name: String, partition: i32) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/assignments/{}/{}.json",
            self.adapter.config.cluster_id, topic_name, partition
        ))
    }
    pub fn partition_assignments_prefix(&self, topic_name: String) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/assignments/{}/",
            self.adapter.config.cluster_id, topic_name
        ))
    }
    pub fn all_assignments_prefix(&self) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/assignments/",
            self.adapter.config.cluster_id
        ))
    }
    pub fn lock_key(&self, lock_name: String) -> String {
        self.adapter.s3_key(&format!(
            "cluster/{}/locks/{}.json",
            self.adapter.config.cluster_id, lock_name
        ))
    }
    pub fn try_update_cluster_metadata(
        &mut self,
        key: String,
        metadata: ClusterMetadata,
    ) -> CasResult {
        let etag = self.get_raw(&key).map(|(_, e)| e).unwrap_or_default();
        let mut meta = metadata;
        meta.metadata_version += 1;
        let v = json!({
            "cluster_id": meta.cluster_id, "controller_id": meta.controller_id,
            "metadata_version": meta.metadata_version, "updated_at": now_ms_cm()
        });
        self.cas_put(key, v.to_string().into_bytes(), etag)
    }
    pub fn cas_put(&mut self, key: String, data: Vec<u8>, etag: String) -> CasResult {
        if let Some((_, current)) = self.get_raw(&key) {
            if !etag.is_empty() && current != etag {
                return CasResult::etag_mismatch;
            }
        }
        self.put_raw(key, data);
        CasResult::success
    }
    pub fn log_cas_retry(&self, _operation: String, _key: String, _attempt: isize) {}
    pub fn try_cas_put_assignment(
        &mut self,
        key: String,
        assignment: PartitionAssignment,
    ) -> CasResult {
        let etag = self.get_raw(&key).map(|(_, e)| e).unwrap_or_default();
        let data = assignment_to_json(&assignment).to_string().into_bytes();
        self.cas_put(key, data, etag)
    }
    pub fn log_assignment_success(&mut self, _assignment: PartitionAssignment, _attempt: isize) {}
    pub fn record_assignment_error(&mut self, _assignment: PartitionAssignment, _key: String) {}
}

pub const cas_max_retries: i64 = 3;

pub const cas_backoff_delays: &'static [u8] = &[50, 200];

pub fn is_etag_mismatch_error(err: Box<dyn std::error::Error + Send + Sync>) -> bool {
    let s = err.to_string().to_lowercase();
    s.contains("etag") || s.contains("precondition") || s.contains("mismatch")
}

pub fn cas_backoff_ms(attempt: isize) -> isize {
    let idx = attempt.max(0) as usize;
    cas_backoff_delays[idx.min(cas_backoff_delays.len().saturating_sub(1))] as isize
}

pub enum CasResult {
    success,
    etag_mismatch,
    version_conflict,
}

pub struct ClusterMetadataConfigHolder {
    pub config: crate::infra::storage::plugins::s3::S3Config,
    pub is_init: bool,
}

pub const g_cluster_metadata_config_holder: &'static str = "";

static CLUSTER_CONFIG_BACKUP: std::sync::OnceLock<
    std::sync::Mutex<Option<crate::infra::storage::plugins::s3::S3Config>>,
> = std::sync::OnceLock::new();

pub fn get_cluster_metadata_config_backup() -> crate::infra::storage::plugins::s3::S3Config {
    let cell = CLUSTER_CONFIG_BACKUP.get_or_init(|| std::sync::Mutex::new(None));
    if let Some(cfg) = cell.lock().unwrap().clone() {
        return cfg;
    }
    crate::infra::storage::plugins::s3::from_storage_config(crate::config::S3StorageConfig {
        endpoint: String::new(),
        bucket: "datacore".to_string(),
        access_key: String::new(),
        secret_key: String::new(),
        region: "us-east-1".to_string(),
        prefix: String::new(),
        timezone: "UTC".to_string(),
        batch_timeout_ms: 1000,
        batch_max_bytes: 1048576,
        min_flush_bytes: 0,
        max_flush_skip_count: 3,
        compaction_interval_ms: 60000,
        target_segment_bytes: 67108864,
        index_cache_ttl_ms: 60000,
        offset_batch_enabled: false,
        offset_flush_interval_ms: 1000,
        offset_flush_threshold_count: 100,
        index_batch_size: 10,
        index_flush_interval_ms: 1000,
        sync_linger_ms: 0,
        use_server_side_copy: false,
        iceberg_enabled: false,
        iceberg_format: "parquet".to_string(),
        iceberg_compression: "snappy".to_string(),
        iceberg_write_mode: "append".to_string(),
        iceberg_partition_by: Vec::new(),
        iceberg_max_rows_per_file: 1000000,
        iceberg_max_file_size_mb: 128,
        iceberg_schema_evolution: true,
        iceberg_format_version: 2,
    })
}

pub fn set_cluster_metadata_config_backup(config: crate::infra::storage::plugins::s3::S3Config) {
    let cell = CLUSTER_CONFIG_BACKUP.get_or_init(|| std::sync::Mutex::new(None));
    *cell.lock().unwrap() = Some(config);
}

pub struct S3ClusterMetadataAdapter {
    pub adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
}

pub fn new_s3_cluster_metadata_adapter(
    adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
) -> Box<S3ClusterMetadataAdapter> {
    Box::new(S3ClusterMetadataAdapter { adapter })
}

pub fn new_s3_cluster_metadata_with_config(
    config: crate::infra::storage::plugins::s3::S3Config,
) -> Result<Box<S3ClusterMetadataAdapter>, String> {
    let adapter = crate::infra::storage::plugins::s3::new_s3_adapter(config)?;
    Ok(new_s3_cluster_metadata_adapter(adapter))
}

pub struct LockInfo {
    pub lock_name: String,
    pub holder_id: String,
    pub expires_at: i64,
    pub acquired_at: i64,
}

impl crate::service::port::BrokerRegistryPort for S3ClusterMetadataAdapter {
    fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        S3ClusterMetadataAdapter::get_broker(self, broker_id)
    }
    fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        S3ClusterMetadataAdapter::list_brokers(self)
    }
    fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        S3ClusterMetadataAdapter::list_active_brokers(self)
    }
}
impl crate::service::port::BrokerLifecyclePort for S3ClusterMetadataAdapter {
    fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
        S3ClusterMetadataAdapter::register_broker(self, info)
    }
    fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        S3ClusterMetadataAdapter::deregister_broker(self, broker_id)
    }
    fn update_broker_heartbeat(&mut self, heartbeat: BrokerHeartbeat) -> Result<(), String> {
        S3ClusterMetadataAdapter::update_broker_heartbeat(self, heartbeat)
    }
}
impl crate::service::port::ClusterStatePort for S3ClusterMetadataAdapter {
    fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        S3ClusterMetadataAdapter::get_cluster_metadata(self)
    }
    fn update_cluster_metadata(&mut self, metadata: ClusterMetadata) -> Result<(), String> {
        S3ClusterMetadataAdapter::update_cluster_metadata(self, metadata)
    }
}
impl crate::service::port::PartitionAssignmentPort for S3ClusterMetadataAdapter {
    fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        S3ClusterMetadataAdapter::get_partition_assignment(self, topic_name, partition)
    }
    fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        S3ClusterMetadataAdapter::list_partition_assignments(self, topic_name)
    }
    fn update_partition_assignment(
        &mut self,
        assignment: PartitionAssignment,
    ) -> Result<(), String> {
        S3ClusterMetadataAdapter::update_partition_assignment(self, assignment)
    }
}
impl crate::service::port::DistributedLockPort for S3ClusterMetadataAdapter {
    fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        S3ClusterMetadataAdapter::try_acquire_lock(self, lock_name, holder_id, ttl_ms)
    }
    fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        S3ClusterMetadataAdapter::release_lock(self, lock_name, holder_id)
    }
    fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        S3ClusterMetadataAdapter::refresh_lock(self, lock_name, holder_id, ttl_ms)
    }
}
impl crate::service::port::BrokerHealthPort for S3ClusterMetadataAdapter {
    fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        S3ClusterMetadataAdapter::mark_broker_dead(self, broker_id)
    }
    fn get_capability(&mut self) -> StorageCapability {
        S3ClusterMetadataAdapter::get_capability(self)
    }
}
impl crate::service::port::ClusterMetadataPort for S3ClusterMetadataAdapter {}
