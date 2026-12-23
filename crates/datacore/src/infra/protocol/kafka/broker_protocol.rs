// Core Kafka protocol implementation for the Rust broker.
// Supports ApiVersions, Metadata, Produce, Fetch, and ListOffsets over
// non-flexible protocol versions (ApiVersions v3 flexible body handled too).

use crate::config::Config;
use crate::infra::protocol::kafka::broker_store::BrokerStore;
use crate::infra::storage::plugins::memory::MemoryStore;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

const API_PRODUCE: i16 = 0;
const API_FETCH: i16 = 1;
const API_LIST_OFFSETS: i16 = 2;
const API_METADATA: i16 = 3;
const API_OFFSET_COMMIT: i16 = 8;
const API_OFFSET_FETCH: i16 = 9;
const API_FIND_COORDINATOR: i16 = 10;
const API_JOIN_GROUP: i16 = 11;
const API_HEARTBEAT: i16 = 12;
const API_LEAVE_GROUP: i16 = 13;
const API_SYNC_GROUP: i16 = 14;
const API_DESCRIBE_GROUPS: i16 = 15;
const API_LIST_GROUPS: i16 = 16;
const API_API_VERSIONS: i16 = 18;
const API_CREATE_TOPICS: i16 = 19;
const API_DELETE_TOPICS: i16 = 20;
const API_INIT_PRODUCER_ID: i16 = 22;
const API_DESCRIBE_CONFIGS: i16 = 32;
const API_DELETE_GROUPS: i16 = 42;

const ERR_NONE: i16 = 0;
const ERR_UNKNOWN_SERVER: i16 = -1;
const ERR_CORRUPT_MESSAGE: i16 = 2;
const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const ERR_INVALID_TOPIC_EXCEPTION: i16 = 17;
const ERR_ILLEGAL_GENERATION: i16 = 22;
const ERR_UNKNOWN_MEMBER_ID: i16 = 25;
const ERR_TOPIC_ALREADY_EXISTS: i16 = 36;
const ERR_GROUP_ID_NOT_FOUND: i16 = 69;

#[derive(Default, Clone)]
struct GroupMemberState {
    metadata: Vec<u8>,
    assignment: Vec<u8>,
    group_instance_id: Option<String>,
}

#[derive(Default, Clone)]
struct GroupState {
    generation_id: i32,
    protocol_type: String,
    protocol_name: String,
    leader: String,
    members: BTreeMap<String, GroupMemberState>,
    next_member: u64,
}

pub struct KafkaBroker {
    config: Config,
    store: Arc<dyn BrokerStore>,
    groups: Mutex<HashMap<String, GroupState>>,
    next_producer_id: AtomicI64,
}

impl KafkaBroker {
    pub fn new(config: Config, store: Arc<MemoryStore>) -> Self {
        Self::new_with_store(config, store)
    }

    pub fn new_with_store(config: Config, store: Arc<dyn BrokerStore>) -> Self {
        Self {
            config,
            store,
            groups: Mutex::new(HashMap::new()),
            next_producer_id: AtomicI64::new(1000),
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn store(&self) -> &Arc<dyn BrokerStore> {
        &self.store
    }

    /// Processes one Kafka request payload (without the 4-byte size prefix)
    /// and returns the response payload (correlation id + body, without size).
    pub fn handle_request(&self, payload: &[u8]) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(payload);
        let api_key = r.read_i16()?;
        let api_version = r.read_i16()?;
        let correlation_id = r.read_i32()?;
        let _client_id = r.read_nullable_string()?;

        let flexible_header = is_flexible_request_header(api_key, api_version);
        if flexible_header {
            r.skip_tagged_fields()?;
        }
        let body = &payload[r.pos..];

        let (response_body, response_version) = match api_key {
            API_API_VERSIONS => {
                let ver = api_version.min(5);
                (self.handle_api_versions(body, ver)?, ver)
            }
            API_METADATA => {
                if api_version > 8 {
                    return Err(format!("unsupported Metadata version {}", api_version));
                }
                (self.handle_metadata(body, api_version)?, api_version)
            }
            API_PRODUCE => {
                if api_version > 8 {
                    return Err(format!("unsupported Produce version {}", api_version));
                }
                (self.handle_produce(body, api_version)?, api_version)
            }
            API_FETCH => {
                if api_version > 11 {
                    return Err(format!("unsupported Fetch version {}", api_version));
                }
                (self.handle_fetch(body, api_version)?, api_version)
            }
            API_LIST_OFFSETS => {
                if api_version > 5 {
                    return Err(format!("unsupported ListOffsets version {}", api_version));
                }
                (self.handle_list_offsets(body, api_version)?, api_version)
            }
            API_OFFSET_COMMIT => {
                if api_version > 7 {
                    return Err(format!("unsupported OffsetCommit version {}", api_version));
                }
                (self.handle_offset_commit(body, api_version)?, api_version)
            }
            API_OFFSET_FETCH => {
                if api_version > 5 {
                    return Err(format!("unsupported OffsetFetch version {}", api_version));
                }
                (self.handle_offset_fetch(body, api_version)?, api_version)
            }
            API_FIND_COORDINATOR => {
                if api_version > 2 {
                    return Err(format!(
                        "unsupported FindCoordinator version {}",
                        api_version
                    ));
                }
                (
                    self.handle_find_coordinator(body, api_version)?,
                    api_version,
                )
            }
            API_CREATE_TOPICS => {
                if api_version > 4 {
                    return Err(format!("unsupported CreateTopics version {}", api_version));
                }
                (self.handle_create_topics(body, api_version)?, api_version)
            }
            API_DELETE_TOPICS => {
                if api_version > 3 {
                    return Err(format!("unsupported DeleteTopics version {}", api_version));
                }
                (self.handle_delete_topics(body, api_version)?, api_version)
            }
            API_JOIN_GROUP => {
                if api_version > 5 {
                    return Err(format!("unsupported JoinGroup version {}", api_version));
                }
                (self.handle_join_group(body, api_version)?, api_version)
            }
            API_SYNC_GROUP => {
                if api_version > 3 {
                    return Err(format!("unsupported SyncGroup version {}", api_version));
                }
                (self.handle_sync_group(body, api_version)?, api_version)
            }
            API_HEARTBEAT => {
                if api_version > 3 {
                    return Err(format!("unsupported Heartbeat version {}", api_version));
                }
                (self.handle_heartbeat(body, api_version)?, api_version)
            }
            API_LEAVE_GROUP => {
                if api_version > 3 {
                    return Err(format!("unsupported LeaveGroup version {}", api_version));
                }
                (self.handle_leave_group(body, api_version)?, api_version)
            }
            API_LIST_GROUPS => {
                if api_version > 2 {
                    return Err(format!("unsupported ListGroups version {}", api_version));
                }
                (self.handle_list_groups(body, api_version)?, api_version)
            }
            API_DESCRIBE_GROUPS => {
                if api_version > 4 {
                    return Err(format!(
                        "unsupported DescribeGroups version {}",
                        api_version
                    ));
                }
                (self.handle_describe_groups(body, api_version)?, api_version)
            }
            API_DELETE_GROUPS => {
                if api_version > 1 {
                    return Err(format!("unsupported DeleteGroups version {}", api_version));
                }
                (self.handle_delete_groups(body, api_version)?, api_version)
            }
            API_INIT_PRODUCER_ID => {
                if api_version > 1 {
                    return Err(format!(
                        "unsupported InitProducerId version {}",
                        api_version
                    ));
                }
                (
                    self.handle_init_producer_id(body, api_version)?,
                    api_version,
                )
            }
            API_DESCRIBE_CONFIGS => {
                if !(1..=3).contains(&api_version) {
                    return Err(format!(
                        "unsupported DescribeConfigs version {}",
                        api_version
                    ));
                }
                (
                    self.handle_describe_configs(body, api_version)?,
                    api_version,
                )
            }
            other => return Err(format!("unsupported API key {}", other)),
        };

        let mut w = Writer::new();
        w.put_i32(correlation_id);
        // Only ApiVersions is guaranteed non-flexible; we advertise non-flexible
        // versions for every other API, so no response header tagged fields.
        if api_key != API_API_VERSIONS && is_flexible_response(api_key, response_version) {
            w.put_uvarint(0);
        }
        w.put_raw(&response_body);
        Ok(w.into_bytes())
    }

    fn handle_api_versions(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        if version >= 3 {
            let mut r = Reader::new(body);
            let _name = r.read_compact_string()?;
            let _ver = r.read_compact_string()?;
            if version >= 5 {
                let _cluster_id = r.read_compact_nullable_string()?;
                let _node_id = r.read_i32()?;
            }
            r.skip_tagged_fields()?;
        }
        let supported: [(i16, i16, i16); 19] = [
            (API_PRODUCE, 0, 8),
            (API_FETCH, 0, 11),
            (API_LIST_OFFSETS, 0, 5),
            (API_METADATA, 0, 8),
            (API_OFFSET_COMMIT, 0, 7),
            (API_OFFSET_FETCH, 0, 5),
            (API_FIND_COORDINATOR, 0, 2),
            (API_JOIN_GROUP, 0, 5),
            (API_HEARTBEAT, 0, 3),
            (API_LEAVE_GROUP, 0, 3),
            (API_SYNC_GROUP, 0, 3),
            (API_DESCRIBE_GROUPS, 0, 4),
            (API_LIST_GROUPS, 0, 2),
            (API_API_VERSIONS, 0, 5),
            (API_CREATE_TOPICS, 0, 4),
            (API_DELETE_TOPICS, 0, 3),
            (API_INIT_PRODUCER_ID, 0, 1),
            (API_DESCRIBE_CONFIGS, 1, 3),
            (API_DELETE_GROUPS, 0, 1),
        ];
        let mut w = Writer::new();
        w.put_i16(ERR_NONE);
        let flexible = version >= 3;
        if flexible {
            w.put_compact_array_len(supported.len());
        } else {
            w.put_array_len(supported.len());
        }
        for (key, min, max) in supported {
            w.put_i16(key);
            w.put_i16(min);
            w.put_i16(max);
            if flexible {
                w.put_uvarint(0);
            }
        }
        if version >= 1 {
            w.put_i32(0);
        }
        if flexible {
            w.put_uvarint(0);
        }
        Ok(w.into_bytes())
    }

    fn handle_metadata(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let topic_count = r.read_array_len()?;
        let mut requested: Vec<String> = Vec::new();
        if topic_count > 0 {
            for _ in 0..topic_count {
                let name = r.read_nullable_string()?.unwrap_or_default();
                if !name.is_empty() {
                    requested.push(name);
                }
            }
        }
        let mut allow_auto_create = true;
        if version >= 4 {
            allow_auto_create = r.read_i8()? != 0;
        }
        if version >= 8 && version <= 10 {
            let _include_cluster = r.read_i8()?;
            let _include_topic = r.read_i8()?;
        }

        let mut topics = if requested.is_empty() {
            self.store.list_topics()
        } else {
            let mut list = Vec::new();
            for name in &requested {
                match self.store.get_topic(name) {
                    Some(t) => list.push(t),
                    None => {
                        if allow_auto_create {
                            if let Ok(t) = self.store.ensure_topic(name, 1) {
                                list.push(t);
                            }
                        } else {
                            list.push(crate::infra::storage::plugins::memory::TopicInfo {
                                name: name.clone(),
                                topic_id: [0u8; 16],
                                partition_count: 0,
                                is_internal: false,
                            });
                        }
                    }
                }
            }
            list
        };
        topics.sort_by(|a, b| a.name.cmp(&b.name));

        let mut w = Writer::new();
        if version >= 3 {
            w.put_i32(0); // throttle_time_ms
        }
        w.put_array_len(1);
        w.put_i32(self.config.broker.broker_id as i32);
        w.put_string(&self.config.broker.advertised_host);
        w.put_i32(self.config.broker.port as i32);
        if version >= 1 {
            w.put_nullable_string(None);
        }
        if version >= 2 {
            w.put_nullable_string(Some(&self.config.broker.cluster_id));
        }
        if version >= 1 {
            w.put_i32(self.config.broker.broker_id as i32);
        }
        w.put_array_len(topics.len());
        for t in &topics {
            let missing = t.partition_count == 0;
            w.put_i16(if missing {
                ERR_UNKNOWN_TOPIC_OR_PARTITION
            } else {
                ERR_NONE
            });
            w.put_string(&t.name);
            if version >= 1 {
                w.put_i8(if t.is_internal { 1 } else { 0 });
            }
            w.put_array_len(if missing {
                0
            } else {
                t.partition_count as usize
            });
            for p in 0..t.partition_count {
                w.put_i16(ERR_NONE);
                w.put_i32(p as i32);
                w.put_i32(self.config.broker.broker_id as i32);
                if version >= 7 {
                    w.put_i32(0); // leader_epoch
                }
                w.put_array_len(1);
                w.put_i32(self.config.broker.broker_id as i32);
                w.put_array_len(1);
                w.put_i32(self.config.broker.broker_id as i32);
                if version >= 5 {
                    w.put_array_len(0);
                }
            }
            if version >= 8 {
                w.put_i32(i32::MIN);
            }
        }
        if version >= 8 && version <= 10 {
            w.put_i32(i32::MIN);
        }
        Ok(w.into_bytes())
    }

    fn handle_produce(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        if version >= 3 {
            let _txn_id = r.read_nullable_string()?;
        }
        let _acks = r.read_i16()?;
        let _timeout_ms = r.read_i32()?;
        let topic_count = r.read_array_len()?;
        struct PartResult {
            index: i32,
            error_code: i16,
            base_offset: i64,
            log_append_time: i64,
            log_start_offset: i64,
        }
        struct TopicResult {
            name: String,
            partitions: Vec<PartResult>,
        }
        let mut results: Vec<TopicResult> = Vec::new();
        for _ in 0..topic_count {
            let name = r.read_string()?;
            let pcount = r.read_array_len()?;
            let mut parts = Vec::new();
            for _ in 0..pcount {
                let index = r.read_i32()?;
                let records = r.read_bytes()?;
                match self.store.append(&name, index, &records) {
                    Ok(out) => parts.push(PartResult {
                        index,
                        error_code: ERR_NONE,
                        base_offset: out.base_offset,
                        log_append_time: out.log_append_time,
                        log_start_offset: out.log_start_offset,
                    }),
                    Err(e) => {
                        let code = if e.contains("unknown") {
                            ERR_UNKNOWN_TOPIC_OR_PARTITION
                        } else if e.contains("record batch")
                            || e.contains("invalid")
                            || e.contains("truncated")
                            || e.contains("magic")
                        {
                            ERR_CORRUPT_MESSAGE
                        } else {
                            ERR_UNKNOWN_SERVER
                        };
                        parts.push(PartResult {
                            index,
                            error_code: code,
                            base_offset: -1,
                            log_append_time: -1,
                            log_start_offset: -1,
                        });
                    }
                }
            }
            results.push(TopicResult {
                name,
                partitions: parts,
            });
        }
        let mut w = Writer::new();
        w.put_array_len(results.len());
        for t in &results {
            w.put_string(&t.name);
            w.put_array_len(t.partitions.len());
            for p in &t.partitions {
                w.put_i32(p.index);
                w.put_i16(p.error_code);
                w.put_i64(p.base_offset);
                if version >= 2 {
                    w.put_i64(p.log_append_time);
                }
                if version >= 5 {
                    w.put_i64(p.log_start_offset);
                }
                if version >= 8 {
                    w.put_array_len(0);
                    w.put_nullable_string(None);
                }
            }
        }
        if version >= 1 {
            w.put_i32(0);
        }
        Ok(w.into_bytes())
    }

    fn handle_fetch(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        if version < 15 {
            let _replica_id = r.read_i32()?;
        }
        let _max_wait_ms = r.read_i32()?;
        let _min_bytes = r.read_i32()?;
        let max_bytes = if version >= 3 {
            r.read_i32()?
        } else {
            i32::MAX
        };
        if version >= 4 {
            let _isolation = r.read_i8()?;
        }
        let session_id = if version >= 7 {
            let _sid = r.read_i32()?;
            let _epoch = r.read_i32()?;
            0
        } else {
            0
        };
        let topic_count = r.read_array_len()?;
        struct PartReq {
            index: i32,
            offset: i64,
            max_bytes: i32,
        }
        struct TopicReq {
            name: String,
            partitions: Vec<PartReq>,
        }
        let mut reqs = Vec::new();
        for _ in 0..topic_count {
            let name = r.read_string()?;
            let pcount = r.read_array_len()?;
            let mut parts = Vec::new();
            for _ in 0..pcount {
                let index = r.read_i32()?;
                if version >= 9 {
                    let _leader_epoch = r.read_i32()?;
                }
                let offset = r.read_i64()?;
                if version >= 5 {
                    let _log_start_offset = r.read_i64()?;
                }
                let pmax = r.read_i32()?;
                parts.push(PartReq {
                    index,
                    offset,
                    max_bytes: pmax,
                });
            }
            reqs.push(TopicReq {
                name,
                partitions: parts,
            });
        }
        if version >= 7 {
            let forgotten_count = r.read_array_len()?;
            for _ in 0..forgotten_count {
                let _name = r.read_string()?;
                let fcount = r.read_array_len()?;
                for _ in 0..fcount {
                    let _ = r.read_i32()?;
                }
            }
        }
        if version >= 11 {
            let _rack = r.read_string()?;
        }

        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        if version >= 7 {
            w.put_i16(ERR_NONE);
            w.put_i32(session_id);
        }
        w.put_array_len(reqs.len());
        for t in &reqs {
            w.put_string(&t.name);
            w.put_array_len(t.partitions.len());
            for p in &t.partitions {
                let limit = if p.max_bytes <= 0 || p.max_bytes > max_bytes {
                    max_bytes
                } else {
                    p.max_bytes
                };
                match self.store.fetch(&t.name, p.index, p.offset, limit) {
                    Ok(out) => {
                        w.put_i32(p.index);
                        w.put_i16(ERR_NONE);
                        w.put_i64(out.high_watermark);
                        if version >= 4 {
                            w.put_i64(out.last_stable_offset);
                        }
                        if version >= 5 {
                            w.put_i64(out.log_start_offset);
                        }
                        if version >= 4 {
                            w.put_array_len(0);
                        }
                        if version >= 11 {
                            w.put_i32(-1);
                        }
                        w.put_bytes(&out.records);
                    }
                    Err(_) => {
                        w.put_i32(p.index);
                        w.put_i16(ERR_UNKNOWN_TOPIC_OR_PARTITION);
                        w.put_i64(-1);
                        if version >= 4 {
                            w.put_i64(-1);
                        }
                        if version >= 5 {
                            w.put_i64(-1);
                        }
                        if version >= 4 {
                            w.put_array_len(0);
                        }
                        if version >= 11 {
                            w.put_i32(-1);
                        }
                        w.put_bytes(&[]);
                    }
                }
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_list_offsets(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let _replica_id = r.read_i32()?;
        if version >= 2 {
            let _isolation = r.read_i8()?;
        }
        let topic_count = r.read_array_len()?;
        struct PRes {
            index: i32,
            error_code: i16,
            timestamp: i64,
            offset: i64,
            leader_epoch: i32,
        }
        struct TRes {
            name: String,
            partitions: Vec<PRes>,
        }
        let mut results = Vec::new();
        for _ in 0..topic_count {
            let name = r.read_string()?;
            let pcount = r.read_array_len()?;
            let mut parts = Vec::new();
            for _ in 0..pcount {
                let index = r.read_i32()?;
                if version >= 4 {
                    let _leader_epoch = r.read_i32()?;
                }
                let timestamp = r.read_i64()?;
                match self.store.list_offset(&name, index, timestamp) {
                    Ok((ts, off)) => parts.push(PRes {
                        index,
                        error_code: ERR_NONE,
                        timestamp: ts,
                        offset: off,
                        leader_epoch: 0,
                    }),
                    Err(_) => parts.push(PRes {
                        index,
                        error_code: ERR_UNKNOWN_TOPIC_OR_PARTITION,
                        timestamp: -1,
                        offset: -1,
                        leader_epoch: -1,
                    }),
                }
            }
            results.push(TRes {
                name,
                partitions: parts,
            });
        }
        let mut w = Writer::new();
        if version >= 2 {
            w.put_i32(0);
        }
        w.put_array_len(results.len());
        for t in &results {
            w.put_string(&t.name);
            w.put_array_len(t.partitions.len());
            for p in &t.partitions {
                w.put_i32(p.index);
                w.put_i16(p.error_code);
                if version >= 1 {
                    w.put_i64(p.timestamp);
                    w.put_i64(p.offset);
                } else {
                    w.put_i64(p.offset);
                }
                if version >= 4 {
                    w.put_i32(p.leader_epoch);
                }
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_find_coordinator(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let _key = r.read_string()?;
        if version >= 1 {
            let _key_type = r.read_i8()?;
        }
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_i16(ERR_NONE);
        if version >= 1 {
            w.put_nullable_string(None);
        }
        w.put_i32(self.config.broker.broker_id as i32);
        w.put_string(&self.config.broker.advertised_host);
        w.put_i32(self.config.broker.port as i32);
        Ok(w.into_bytes())
    }

    fn handle_offset_commit(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        if version >= 1 {
            let _generation = r.read_i32()?;
            let _member_id = r.read_string()?;
        }
        if version >= 7 {
            let _group_instance_id = r.read_nullable_string()?;
        }
        if (2..=4).contains(&version) {
            let _retention = r.read_i64()?;
        }
        let tcount = r.read_array_len()?;
        struct T {
            name: String,
            parts: Vec<i32>,
        }
        let mut topics = Vec::new();
        for _ in 0..tcount {
            let name = r.read_string()?;
            let pcount = r.read_array_len()?;
            let mut parts = Vec::new();
            for _ in 0..pcount {
                let index = r.read_i32()?;
                let offset = r.read_i64()?;
                if version >= 6 {
                    let _leader_epoch = r.read_i32()?;
                }
                if (1..=4).contains(&version) {
                    let _commit_ts = r.read_i64()?;
                }
                let _metadata = r.read_nullable_string()?;
                self.store.commit_offset(&group_id, &name, index, offset);
                parts.push(index);
            }
            topics.push(T { name, parts });
        }
        let mut w = Writer::new();
        if version >= 3 {
            w.put_i32(0);
        }
        w.put_array_len(topics.len());
        for t in &topics {
            w.put_string(&t.name);
            w.put_array_len(t.parts.len());
            for p in &t.parts {
                w.put_i32(*p);
                w.put_i16(ERR_NONE);
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_offset_fetch(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        let tcount = r.read_array_len()?;
        struct T {
            name: String,
            parts: Vec<i32>,
        }
        let mut topics = Vec::new();
        if tcount >= 0 {
            for _ in 0..tcount {
                let name = r.read_string()?;
                let pcount = r.read_array_len()?;
                let mut parts = Vec::new();
                for _ in 0..pcount {
                    parts.push(r.read_i32()?);
                }
                topics.push(T { name, parts });
            }
        } else {
            let mut by_topic: std::collections::BTreeMap<String, Vec<i32>> =
                std::collections::BTreeMap::new();
            for (t, p, _) in self.store.list_group_offsets(&group_id) {
                by_topic.entry(t).or_default().push(p);
            }
            for (name, parts) in by_topic {
                topics.push(T { name, parts });
            }
        }
        let mut w = Writer::new();
        if version >= 3 {
            w.put_i32(0);
        }
        w.put_array_len(topics.len());
        for t in &topics {
            w.put_string(&t.name);
            w.put_array_len(t.parts.len());
            for p in &t.parts {
                let offset = self
                    .store
                    .fetch_offset(&group_id, &t.name, *p)
                    .unwrap_or(-1);
                w.put_i32(*p);
                w.put_i64(offset);
                if version >= 5 {
                    w.put_i32(-1);
                }
                w.put_nullable_string(None);
                w.put_i16(ERR_NONE);
            }
        }
        if version >= 2 {
            w.put_i16(ERR_NONE);
        }
        Ok(w.into_bytes())
    }

    fn handle_create_topics(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let count = r.read_array_len()?;
        struct T {
            name: String,
            partitions: i32,
            error_code: i16,
            error_message: Option<String>,
        }
        let mut results = Vec::new();
        for _ in 0..count {
            let name = r.read_string()?;
            let num_partitions = r.read_i32()?;
            let _replication_factor = r.read_i16()?;
            let acount = r.read_array_len()?;
            for _ in 0..acount.max(0) {
                let _partition = r.read_i32()?;
                let rcount = r.read_array_len()?;
                for _ in 0..rcount.max(0) {
                    let _broker = r.read_i32()?;
                }
            }
            let ccount = r.read_array_len()?;
            for _ in 0..ccount.max(0) {
                let _cname = r.read_string()?;
                let _cvalue = r.read_nullable_string()?;
            }
            let partitions = if num_partitions <= 0 {
                1
            } else {
                num_partitions
            };
            match self.store.create_topic(&name, partitions as isize, false) {
                Ok(_) => results.push(T {
                    name,
                    partitions,
                    error_code: ERR_NONE,
                    error_message: None,
                }),
                Err(e) => {
                    let code = if e.contains("already exists") {
                        ERR_TOPIC_ALREADY_EXISTS
                    } else if e.contains("empty") {
                        ERR_INVALID_TOPIC_EXCEPTION
                    } else {
                        ERR_UNKNOWN_SERVER
                    };
                    results.push(T {
                        name,
                        partitions,
                        error_code: code,
                        error_message: Some(e),
                    });
                }
            }
        }
        let _timeout = r.read_i32()?;
        if version >= 4 {
            let _validate_only = r.read_i8()?;
        }
        let mut w = Writer::new();
        if version >= 2 {
            w.put_i32(0);
        }
        w.put_array_len(results.len());
        for t in &results {
            w.put_string(&t.name);
            w.put_i16(t.error_code);
            if version >= 1 {
                w.put_nullable_string(t.error_message.as_deref());
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_delete_topics(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let count = r.read_array_len()?;
        struct T {
            name: String,
            error_code: i16,
            error_message: Option<String>,
        }
        let mut results = Vec::new();
        for _ in 0..count {
            let name = r.read_string()?;
            match self.store.delete_topic(&name) {
                Ok(()) => results.push(T {
                    name,
                    error_code: ERR_NONE,
                    error_message: None,
                }),
                Err(e) => results.push(T {
                    name,
                    error_code: ERR_UNKNOWN_TOPIC_OR_PARTITION,
                    error_message: Some(e),
                }),
            }
        }
        let _timeout = r.read_i32()?;
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_array_len(results.len());
        for t in &results {
            w.put_string(&t.name);
            w.put_i16(t.error_code);
            if version >= 5 {
                w.put_nullable_string(t.error_message.as_deref());
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_join_group(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        let _session_timeout_ms = r.read_i32()?;
        if version >= 1 {
            let _rebalance_timeout_ms = r.read_i32()?;
        }
        let mut member_id = r.read_string()?;
        if version >= 5 {
            let _group_instance_id = r.read_nullable_string()?;
        }
        let protocol_type = r.read_string()?;
        let pcount = r.read_array_len()?;
        let mut protocols: Vec<(String, Vec<u8>)> = Vec::new();
        for _ in 0..pcount.max(0) {
            let name = r.read_string()?;
            let metadata = r.read_bytes()?;
            protocols.push((name, metadata));
        }
        let mut groups = self.groups.lock().unwrap();
        let group = groups.entry(group_id.clone()).or_default();
        if member_id.is_empty() {
            group.next_member += 1;
            member_id = format!("member-{}", group.next_member);
        }
        let protocol_name = protocols
            .first()
            .map(|(n, _)| n.clone())
            .unwrap_or_default();
        let metadata = protocols
            .first()
            .map(|(_, m)| m.clone())
            .unwrap_or_default();
        let is_new = !group.members.contains_key(&member_id);
        if is_new {
            group.generation_id += 1;
            group.members.insert(
                member_id.clone(),
                GroupMemberState {
                    metadata,
                    assignment: Vec::new(),
                    group_instance_id: None,
                },
            );
            if group.leader.is_empty() {
                group.leader = member_id.clone();
            }
        }
        if !protocol_type.is_empty() {
            group.protocol_type = protocol_type;
        }
        if !protocol_name.is_empty() {
            group.protocol_name = protocol_name;
        }
        let is_leader = group.leader == member_id;
        let members: Vec<(String, Vec<u8>)> = if is_leader {
            group
                .members
                .iter()
                .map(|(id, m)| (id.clone(), m.metadata.clone()))
                .collect()
        } else {
            Vec::new()
        };
        let resp = (
            group.generation_id,
            group.protocol_name.clone(),
            group.leader.clone(),
            members,
        );
        drop(groups);
        let (generation_id, protocol_name, leader, members) = resp;
        let mut w = Writer::new();
        if version >= 2 {
            w.put_i32(0);
        }
        w.put_i16(ERR_NONE);
        w.put_i32(generation_id);
        w.put_string(&protocol_name);
        w.put_string(&leader);
        w.put_string(&member_id);
        w.put_array_len(members.len());
        for (mid, meta) in &members {
            w.put_string(mid);
            if version >= 5 {
                w.put_nullable_string(None);
            }
            w.put_bytes(meta);
        }
        Ok(w.into_bytes())
    }

    fn handle_sync_group(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        let generation_id = r.read_i32()?;
        let member_id = r.read_string()?;
        if version >= 3 {
            let _group_instance_id = r.read_nullable_string()?;
        }
        let acount = r.read_array_len()?;
        let mut assignments = Vec::new();
        for _ in 0..acount.max(0) {
            let mid = r.read_string()?;
            let assignment = r.read_bytes()?;
            assignments.push((mid, assignment));
        }
        let mut groups = self.groups.lock().unwrap();
        let mut error_code = ERR_NONE;
        let mut assignment = Vec::new();
        if let Some(group) = groups.get_mut(&group_id) {
            if generation_id != group.generation_id {
                error_code = ERR_ILLEGAL_GENERATION;
            } else if !group.members.contains_key(&member_id) {
                error_code = ERR_UNKNOWN_MEMBER_ID;
            } else {
                if !assignments.is_empty() {
                    for (mid, a) in &assignments {
                        if let Some(m) = group.members.get_mut(mid) {
                            m.assignment = a.clone();
                        }
                    }
                }
                assignment = group
                    .members
                    .get(&member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
            }
        } else {
            error_code = ERR_UNKNOWN_MEMBER_ID;
        }
        drop(groups);
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_i16(error_code);
        w.put_bytes(&assignment);
        Ok(w.into_bytes())
    }

    fn handle_heartbeat(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        let generation_id = r.read_i32()?;
        let member_id = r.read_string()?;
        if version >= 3 {
            let _group_instance_id = r.read_nullable_string()?;
        }
        let groups = self.groups.lock().unwrap();
        let error_code = match groups.get(&group_id) {
            Some(g) if g.generation_id != generation_id => ERR_ILLEGAL_GENERATION,
            Some(g) if !g.members.contains_key(&member_id) => ERR_UNKNOWN_MEMBER_ID,
            Some(_) => ERR_NONE,
            None => ERR_UNKNOWN_MEMBER_ID,
        };
        drop(groups);
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_i16(error_code);
        Ok(w.into_bytes())
    }

    fn handle_leave_group(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let group_id = r.read_string()?;
        let mut member_ids = Vec::new();
        if version <= 2 {
            member_ids.push(r.read_string()?);
        } else {
            let count = r.read_array_len()?;
            for _ in 0..count.max(0) {
                let mid = r.read_string()?;
                let _group_instance_id = r.read_nullable_string()?;
                member_ids.push(mid);
            }
        }
        let mut groups = self.groups.lock().unwrap();
        let mut results = Vec::new();
        if let Some(group) = groups.get_mut(&group_id) {
            for mid in &member_ids {
                let existed = group.members.remove(mid).is_some();
                if group.leader == *mid {
                    group.leader = group.members.keys().next().cloned().unwrap_or_default();
                }
                results.push((
                    mid.clone(),
                    if existed {
                        ERR_NONE
                    } else {
                        ERR_UNKNOWN_MEMBER_ID
                    },
                ));
            }
            if group.members.is_empty() {
                group.generation_id += 1;
            }
        } else {
            for mid in &member_ids {
                results.push((mid.clone(), ERR_UNKNOWN_MEMBER_ID));
            }
        }
        drop(groups);
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_i16(ERR_NONE);
        if version >= 3 {
            w.put_array_len(results.len());
            for (mid, code) in &results {
                w.put_string(mid);
                w.put_nullable_string(None);
                w.put_i16(*code);
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_list_groups(&self, _body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let groups = self.groups.lock().unwrap();
        let mut list: Vec<(String, String)> = groups
            .iter()
            .map(|(id, g)| (id.clone(), g.protocol_type.clone()))
            .collect();
        list.sort_by(|a, b| a.0.cmp(&b.0));
        drop(groups);
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_i16(ERR_NONE);
        w.put_array_len(list.len());
        for (id, ptype) in &list {
            w.put_string(id);
            w.put_string(ptype);
        }
        Ok(w.into_bytes())
    }

    fn handle_describe_groups(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let count = r.read_array_len()?;
        let mut ids = Vec::new();
        for _ in 0..count.max(0) {
            ids.push(r.read_string()?);
        }
        if version >= 3 {
            let _include_authorized = r.read_i8()?;
        }
        let groups = self.groups.lock().unwrap();
        let mut w = Writer::new();
        if version >= 1 {
            w.put_i32(0);
        }
        w.put_array_len(ids.len());
        for id in &ids {
            match groups.get(id) {
                Some(g) => {
                    w.put_i16(ERR_NONE);
                    w.put_string(id);
                    w.put_string(if g.members.is_empty() {
                        "Empty"
                    } else {
                        "Stable"
                    });
                    w.put_string(&g.protocol_type);
                    w.put_string(&g.protocol_name);
                    w.put_array_len(g.members.len());
                    for (mid, m) in &g.members {
                        w.put_string(mid);
                        if version >= 4 {
                            w.put_nullable_string(m.group_instance_id.as_deref());
                        }
                        w.put_string("");
                        w.put_string("");
                        w.put_bytes(&m.metadata);
                        w.put_bytes(&m.assignment);
                    }
                    if version >= 3 {
                        w.put_i32(i32::MIN);
                    }
                }
                None => {
                    w.put_i16(ERR_GROUP_ID_NOT_FOUND);
                    w.put_string(id);
                    w.put_string("Dead");
                    w.put_string("");
                    w.put_string("");
                    w.put_array_len(0);
                    if version >= 3 {
                        w.put_i32(i32::MIN);
                    }
                }
            }
        }
        Ok(w.into_bytes())
    }

    fn handle_delete_groups(&self, body: &[u8], _version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let count = r.read_array_len()?;
        let mut ids = Vec::new();
        for _ in 0..count.max(0) {
            ids.push(r.read_string()?);
        }
        let mut groups = self.groups.lock().unwrap();
        let mut results = Vec::new();
        for id in ids {
            let code = if groups.remove(&id).is_some() {
                ERR_NONE
            } else {
                ERR_GROUP_ID_NOT_FOUND
            };
            results.push((id, code));
        }
        drop(groups);
        let mut w = Writer::new();
        w.put_i32(0);
        w.put_array_len(results.len());
        for (id, code) in &results {
            w.put_string(id);
            w.put_i16(*code);
        }
        Ok(w.into_bytes())
    }

    fn handle_init_producer_id(&self, body: &[u8], _version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let _transactional_id = r.read_nullable_string()?;
        let _transaction_timeout_ms = r.read_i32()?;
        let producer_id = self.next_producer_id.fetch_add(1, Ordering::Relaxed);
        let mut w = Writer::new();
        w.put_i32(0); // throttle_time_ms
        w.put_i16(ERR_NONE);
        w.put_i64(producer_id);
        w.put_i16(0); // producer_epoch
        Ok(w.into_bytes())
    }

    fn handle_describe_configs(&self, body: &[u8], version: i16) -> Result<Vec<u8>, String> {
        let mut r = Reader::new(body);
        let count = r.read_array_len()?;
        struct Res {
            resource_type: i8,
            resource_name: String,
            error_code: i16,
        }
        let mut resources = Vec::new();
        for _ in 0..count.max(0) {
            let resource_type = r.read_i8()?;
            let resource_name = r.read_string()?;
            let key_count = r.read_array_len()?;
            if key_count > 0 {
                for _ in 0..key_count {
                    let _ = r.read_string()?;
                }
            }
            let error_code = if resource_type == 2 {
                if self.store.get_topic(&resource_name).is_some() {
                    ERR_NONE
                } else {
                    ERR_UNKNOWN_TOPIC_OR_PARTITION
                }
            } else {
                ERR_NONE
            };
            resources.push(Res {
                resource_type,
                resource_name,
                error_code,
            });
        }
        if version >= 1 {
            let _include_synonyms = r.read_i8()?;
        }
        if version >= 3 {
            let _include_documentation = r.read_i8()?;
        }
        let mut w = Writer::new();
        w.put_i32(0); // throttle_time_ms
        w.put_array_len(resources.len());
        for res in &resources {
            w.put_i16(res.error_code);
            if res.error_code == ERR_NONE {
                w.put_nullable_string(None);
            } else {
                w.put_nullable_string(Some("unknown topic"));
            }
            w.put_i8(res.resource_type);
            w.put_string(&res.resource_name);
            w.put_array_len(0); // configs
        }
        Ok(w.into_bytes())
    }
}

fn is_flexible_request_header(api_key: i16, version: i16) -> bool {
    match api_key {
        API_PRODUCE => version >= 9,
        API_FETCH => version >= 12,
        API_LIST_OFFSETS => version >= 6,
        API_METADATA => version >= 9,
        API_API_VERSIONS => version >= 3,
        _ => false,
    }
}

fn is_flexible_response(api_key: i16, version: i16) -> bool {
    is_flexible_request_header(api_key, version)
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.remaining() < n {
            return Err("not enough data".to_string());
        }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn read_i8(&mut self) -> Result<i8, String> {
        Ok(self.take(1)?[0] as i8)
    }

    fn read_i16(&mut self) -> Result<i16, String> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn read_i32(&mut self) -> Result<i32, String> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_string(&mut self) -> Result<String, String> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(String::new());
        }
        let bytes = self.take(len as usize)?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    fn read_nullable_string(&mut self) -> Result<Option<String>, String> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(None);
        }
        let bytes = self.take(len as usize)?;
        Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
    }

    fn read_array_len(&mut self) -> Result<i32, String> {
        self.read_i32()
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(Vec::new());
        }
        Ok(self.take(len as usize)?.to_vec())
    }

    fn read_uvarint(&mut self) -> Result<u64, String> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.take(1)?[0];
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift >= 64 {
                return Err("uvarint overflow".to_string());
            }
        }
        Ok(result)
    }

    fn read_compact_string(&mut self) -> Result<String, String> {
        let len = self.read_uvarint()?;
        if len == 0 {
            return Ok(String::new());
        }
        let actual = (len - 1) as usize;
        let bytes = self.take(actual)?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    fn read_compact_nullable_string(&mut self) -> Result<Option<String>, String> {
        let len = self.read_uvarint()?;
        if len == 0 {
            return Ok(None);
        }
        let actual = (len - 1) as usize;
        let bytes = self.take(actual)?;
        Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
    }

    fn skip_tagged_fields(&mut self) -> Result<(), String> {
        let count = self.read_uvarint()?;
        for _ in 0..count {
            let _tag = self.read_uvarint()?;
            let size = self.read_uvarint()? as usize;
            let _ = self.take(size)?;
        }
        Ok(())
    }
}

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self { buf: Vec::new() }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    fn put_raw(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    fn put_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    fn put_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_uvarint(&mut self, mut v: u64) {
        loop {
            if v < 0x80 {
                self.buf.push(v as u8);
                break;
            }
            self.buf.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
    }

    fn put_string(&mut self, s: &str) {
        self.put_i16(s.len() as i16);
        self.put_raw(s.as_bytes());
    }

    fn put_nullable_string(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.put_string(s),
            None => self.put_i16(-1),
        }
    }

    fn put_array_len(&mut self, len: usize) {
        self.put_i32(len as i32);
    }

    fn put_compact_array_len(&mut self, len: usize) {
        self.put_uvarint((len as u64) + 1);
    }

    fn put_bytes(&mut self, data: &[u8]) {
        self.put_i32(data.len() as i32);
        self.put_raw(data);
    }
}
