// PostgreSQL cluster metadata port (brokers, assignments, distributed locks).

use crate::domain::{
    BrokerEndpoint, BrokerHeartbeat, BrokerInfo, BrokerStatus, ClusterMetadata,
    PartitionAssignment, StorageCapability,
};
use serde_json::{json, Value};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn cluster_state(pool: &mut Value) -> &mut serde_json::Map<String, Value> {
    if !pool.is_object() {
        *pool = json!({"brokers":{},"assignments":{},"locks":{}});
    }
    let obj = pool.as_object_mut().unwrap();
    for key in ["brokers", "assignments", "locks"] {
        if !obj.contains_key(key) {
            obj.insert(key.to_string(), json!({}));
        }
    }
    obj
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
        "status": broker_status_to_string(b.status),
        "registered_at": b.registered_at,
        "last_heartbeat": b.last_heartbeat,
        "version": b.version,
        "features": b.features,
    })
}

fn broker_from_json(v: &Value) -> Option<BrokerInfo> {
    Some(BrokerInfo {
        broker_id: v.get("broker_id")?.as_i64()? as i32,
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
        status: string_to_broker_status(
            v.get("status")
                .and_then(|x| x.as_str())
                .unwrap_or("ACTIVE")
                .to_string(),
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
    })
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

fn assignment_from_json(v: &Value) -> Option<PartitionAssignment> {
    Some(PartitionAssignment {
        topic_name: v.get("topic_name")?.as_str()?.to_string(),
        topic_id: v
            .get("topic_id")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|n| n.as_u64().map(|x| x as u8))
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
    })
}

fn metadata_to_json(m: &ClusterMetadata) -> Value {
    json!({
        "cluster_id": m.cluster_id,
        "controller_id": m.controller_id,
        "brokers": m.brokers.iter().map(broker_to_json).collect::<Vec<_>>(),
        "metadata_version": m.metadata_version,
        "updated_at": m.updated_at,
    })
}

fn metadata_from_json(v: &Value) -> Option<ClusterMetadata> {
    Some(ClusterMetadata {
        cluster_id: v.get("cluster_id")?.as_str()?.to_string(),
        controller_id: v
            .get("controller_id")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1) as i32,
        brokers: v
            .get("brokers")
            .and_then(|x| x.as_array())
            .map(|a| a.iter().filter_map(broker_from_json).collect())
            .unwrap_or_default(),
        metadata_version: v
            .get("metadata_version")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        updated_at: v.get("updated_at").and_then(|x| x.as_i64()).unwrap_or(0),
    })
}

impl PostgresClusterMetadataPort {
    pub fn init_cluster_schema(&mut self) -> Result<(), String> {
        let _ = cluster_state(&mut self.pool);
        Ok(())
    }
    pub fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
        let state = cluster_state(&mut self.pool);
        let brokers = state.get_mut("brokers").unwrap().as_object_mut().unwrap();
        brokers.insert(info.broker_id.to_string(), broker_to_json(&info));
        Ok(info)
    }
    pub fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        let state = cluster_state(&mut self.pool);
        let brokers = state.get_mut("brokers").unwrap().as_object_mut().unwrap();
        if brokers.remove(&broker_id.to_string()).is_none() {
            return Err("broker not found".to_string());
        }
        Ok(())
    }
    pub fn update_broker_heartbeat(&mut self, heartbeat: BrokerHeartbeat) -> Result<(), String> {
        let state = cluster_state(&mut self.pool);
        let brokers = state.get_mut("brokers").unwrap().as_object_mut().unwrap();
        let key = heartbeat.broker_id.to_string();
        let Some(b) = brokers.get_mut(&key) else {
            return Err("broker not found".to_string());
        };
        b["last_heartbeat"] = json!(heartbeat.timestamp);
        if heartbeat.wants_shutdown {
            b["status"] = json!("SHUTDOWN");
        }
        Ok(())
    }
    pub fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        let state = cluster_state(&mut self.pool);
        state
            .get("brokers")
            .and_then(|x| x.as_object())
            .and_then(|o| o.get(&broker_id.to_string()))
            .and_then(broker_from_json)
            .ok_or_else(|| "broker not found".to_string())
    }
    pub fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let state = cluster_state(&mut self.pool);
        let mut list: Vec<BrokerInfo> = state
            .get("brokers")
            .and_then(|x| x.as_object())
            .map(|o| o.values().filter_map(broker_from_json).collect())
            .unwrap_or_default();
        list.sort_by_key(|b| b.broker_id);
        Ok(list)
    }
    pub fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let mut list = self.list_brokers()?;
        list.retain(|b| b.status == BrokerStatus::active);
        Ok(list)
    }
    pub fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        let brokers = self.list_brokers()?;
        let state = cluster_state(&mut self.pool);
        if let Some(v) = state.get("metadata") {
            if let Some(mut m) = metadata_from_json(v) {
                m.brokers = brokers;
                return Ok(m);
            }
        }
        let mut m = crate::domain::new_cluster_metadata(self.cluster_id.clone());
        m.brokers = brokers;
        m.metadata_version = 1;
        m.updated_at = now_ms();
        Ok(m)
    }
    pub fn update_cluster_metadata(&mut self, metadata: ClusterMetadata) -> Result<(), String> {
        let state = cluster_state(&mut self.pool);
        state.insert("metadata".to_string(), metadata_to_json(&metadata));
        Ok(())
    }
    pub fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        let key = format!("{}:{}", topic_name, partition);
        let state = cluster_state(&mut self.pool);
        state
            .get("assignments")
            .and_then(|x| x.as_object())
            .and_then(|o| o.get(&key))
            .and_then(assignment_from_json)
            .ok_or_else(|| "partition assignment not found".to_string())
    }
    pub fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        let prefix = format!("{}:", topic_name);
        let state = cluster_state(&mut self.pool);
        let mut list: Vec<PartitionAssignment> = state
            .get("assignments")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .filter_map(|(_, v)| assignment_from_json(v))
                    .collect()
            })
            .unwrap_or_default();
        list.sort_by_key(|a| a.partition);
        Ok(list)
    }
    pub fn update_partition_assignment(
        &mut self,
        assignment: PartitionAssignment,
    ) -> Result<(), String> {
        let key = format!("{}:{}", assignment.topic_name, assignment.partition);
        let state = cluster_state(&mut self.pool);
        state
            .get_mut("assignments")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert(key, assignment_to_json(&assignment));
        Ok(())
    }
    pub fn list_all_partition_assignments(&mut self) -> Result<Vec<PartitionAssignment>, String> {
        let state = cluster_state(&mut self.pool);
        let mut list: Vec<PartitionAssignment> = state
            .get("assignments")
            .and_then(|x| x.as_object())
            .map(|o| o.values().filter_map(assignment_from_json).collect())
            .unwrap_or_default();
        list.sort_by(|a, b| {
            a.topic_name
                .cmp(&b.topic_name)
                .then(a.partition.cmp(&b.partition))
        });
        Ok(list)
    }
    pub fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        let now = now_ms();
        let state = cluster_state(&mut self.pool);
        let locks = state.get_mut("locks").unwrap().as_object_mut().unwrap();
        if let Some(existing) = locks.get(&lock_name) {
            let holder = existing
                .get("holder")
                .and_then(|x| x.as_str())
                .unwrap_or("");
            let expires = existing
                .get("expires_at")
                .and_then(|x| x.as_i64())
                .unwrap_or(0);
            if holder != holder_id && expires > now {
                return Ok(false);
            }
        }
        locks.insert(
            lock_name,
            json!({"holder": holder_id, "expires_at": now + ttl_ms}),
        );
        Ok(true)
    }
    pub fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        let state = cluster_state(&mut self.pool);
        let locks = state.get_mut("locks").unwrap().as_object_mut().unwrap();
        let matches = locks
            .get(&lock_name)
            .and_then(|l| l.get("holder"))
            .and_then(|h| h.as_str())
            .map(|h| h == holder_id)
            .unwrap_or(false);
        if matches {
            locks.remove(&lock_name);
        }
        Ok(())
    }
    pub fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        let now = now_ms();
        let state = cluster_state(&mut self.pool);
        let locks = state.get_mut("locks").unwrap().as_object_mut().unwrap();
        let Some(lock) = locks.get_mut(&lock_name) else {
            return Ok(false);
        };
        let holder = lock.get("holder").and_then(|x| x.as_str()).unwrap_or("");
        let expires = lock.get("expires_at").and_then(|x| x.as_i64()).unwrap_or(0);
        if holder != holder_id || expires <= now {
            return Ok(false);
        }
        lock["expires_at"] = json!(now + ttl_ms);
        Ok(true)
    }
    pub fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        let state = cluster_state(&mut self.pool);
        let brokers = state.get_mut("brokers").unwrap().as_object_mut().unwrap();
        let Some(b) = brokers.get_mut(&broker_id.to_string()) else {
            return Err("broker not found".to_string());
        };
        b["status"] = json!("DEAD");
        Ok(())
    }
    pub fn get_capability(&self) -> StorageCapability {
        StorageCapability {
            name: "postgresql".to_string(),
            supports_multi_broker: true,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: true,
            is_distributed: true,
        }
    }
}

pub struct PostgresClusterMetadataPort {
    pub pool: Value,
    pub cluster_id: String,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_cluster_metadata_port(
    pool: Value,
    cluster_id: String,
) -> Result<Box<PostgresClusterMetadataPort>, String> {
    let mut port = PostgresClusterMetadataPort {
        pool,
        cluster_id,
        lock: std::sync::RwLock::new(()),
    };
    port.init_cluster_schema()?;
    Ok(Box::new(port))
}

pub fn broker_status_to_string(status: BrokerStatus) -> String {
    match status {
        BrokerStatus::starting => "STARTING",
        BrokerStatus::active => "ACTIVE",
        BrokerStatus::draining => "DRAINING",
        BrokerStatus::shutdown => "SHUTDOWN",
        BrokerStatus::dead => "DEAD",
    }
    .to_string()
}

pub fn string_to_broker_status(s: String) -> BrokerStatus {
    match s.to_uppercase().as_str() {
        "STARTING" => BrokerStatus::starting,
        "ACTIVE" => BrokerStatus::active,
        "DRAINING" => BrokerStatus::draining,
        "SHUTDOWN" => BrokerStatus::shutdown,
        "DEAD" => BrokerStatus::dead,
        _ => BrokerStatus::starting,
    }
}

pub fn parse_pg_int_array(s: String) -> Vec<i32> {
    let trimmed = s.trim().trim_start_matches('{').trim_end_matches('}');
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed
        .split(',')
        .filter_map(|x| x.trim().parse::<i32>().ok())
        .collect()
}

pub fn parse_pg_bytea(s: String) -> Vec<u8> {
    if let Some(hex) = s.strip_prefix("\\x") {
        return parse_hex_string(hex.to_string());
    }
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            if bytes[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
                continue;
            }
            let mut j = i + 1;
            while j < bytes.len() && j < i + 4 && (bytes[j] as char).is_digit(8) {
                j += 1;
            }
            if j > i + 1 {
                let oct = std::str::from_utf8(&bytes[i + 1..j]).unwrap_or("0");
                out.push(parse_octal(oct.to_string()) as u8);
                i = j;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

pub fn parse_hex_string(s: String) -> Vec<u8> {
    let clean: Vec<char> = s.chars().filter(|c| c.is_ascii_hexdigit()).collect();
    clean
        .chunks(2)
        .filter(|c| c.len() == 2)
        .filter_map(|c| u8::from_str_radix(&c.iter().collect::<String>(), 16).ok())
        .collect()
}

pub fn is_octal(s: String) -> bool {
    !s.is_empty() && s.chars().all(|c| ('0'..='7').contains(&c))
}

pub fn parse_octal(s: String) -> isize {
    isize::from_str_radix(s.trim(), 8).unwrap_or(0)
}

pub fn format_pg_int_array(arr: Vec<i32>) -> String {
    format!(
        "{{{}}}",
        arr.iter()
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
}

pub fn format_pg_bytea(data: Vec<u8>) -> String {
    format!(
        "\\x{}",
        data.iter()
            .map(|b| format!("{:02x}", b))
            .collect::<String>()
    )
}

impl crate::service::port::BrokerRegistryPort for PostgresClusterMetadataPort {
    fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        PostgresClusterMetadataPort::get_broker(self, broker_id)
    }
    fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        PostgresClusterMetadataPort::list_brokers(self)
    }
    fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        PostgresClusterMetadataPort::list_active_brokers(self)
    }
}

impl crate::service::port::BrokerLifecyclePort for PostgresClusterMetadataPort {
    fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
        PostgresClusterMetadataPort::register_broker(self, info)
    }
    fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        PostgresClusterMetadataPort::deregister_broker(self, broker_id)
    }
    fn update_broker_heartbeat(&mut self, heartbeat: BrokerHeartbeat) -> Result<(), String> {
        PostgresClusterMetadataPort::update_broker_heartbeat(self, heartbeat)
    }
}

impl crate::service::port::ClusterStatePort for PostgresClusterMetadataPort {
    fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        PostgresClusterMetadataPort::get_cluster_metadata(self)
    }
    fn update_cluster_metadata(&mut self, metadata: ClusterMetadata) -> Result<(), String> {
        PostgresClusterMetadataPort::update_cluster_metadata(self, metadata)
    }
}

impl crate::service::port::PartitionAssignmentPort for PostgresClusterMetadataPort {
    fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        PostgresClusterMetadataPort::get_partition_assignment(self, topic_name, partition)
    }
    fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        PostgresClusterMetadataPort::list_partition_assignments(self, topic_name)
    }
    fn update_partition_assignment(
        &mut self,
        assignment: PartitionAssignment,
    ) -> Result<(), String> {
        PostgresClusterMetadataPort::update_partition_assignment(self, assignment)
    }
}

impl crate::service::port::DistributedLockPort for PostgresClusterMetadataPort {
    fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        PostgresClusterMetadataPort::try_acquire_lock(self, lock_name, holder_id, ttl_ms)
    }
    fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        PostgresClusterMetadataPort::release_lock(self, lock_name, holder_id)
    }
    fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        PostgresClusterMetadataPort::refresh_lock(self, lock_name, holder_id, ttl_ms)
    }
}

impl crate::service::port::BrokerHealthPort for PostgresClusterMetadataPort {
    fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        PostgresClusterMetadataPort::mark_broker_dead(self, broker_id)
    }
    fn get_capability(&mut self) -> StorageCapability {
        PostgresClusterMetadataPort::get_capability(self)
    }
}

impl crate::service::port::ClusterMetadataPort for PostgresClusterMetadataPort {}
