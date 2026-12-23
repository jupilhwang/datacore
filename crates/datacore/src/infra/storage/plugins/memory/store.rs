// In-memory storage engine for the Rust broker core.
// Stores raw Kafka record batches per topic-partition and assigns offsets.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;
use std::time::{SystemTime, UNIX_EPOCH};

static TOPIC_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct TopicInfo {
    pub name: String,
    pub topic_id: [u8; 16],
    pub partition_count: isize,
    pub is_internal: bool,
}

#[derive(Clone, Debug)]
pub struct AppendOutcome {
    pub base_offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
    pub record_count: isize,
}

#[derive(Clone, Debug)]
pub struct FetchOutcome {
    pub records: Vec<u8>,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
}

#[derive(Clone, Debug, Default)]
struct StoredBatch {
    base_offset: i64,
    last_offset: i64,
    max_timestamp: i64,
    data: Vec<u8>,
}

#[derive(Clone, Debug, Default)]
struct PartitionState {
    batches: Vec<StoredBatch>,
    next_offset: i64,
    log_start_offset: i64,
}

#[derive(Clone, Debug)]
struct TopicState {
    info: TopicInfo,
    partitions: Vec<PartitionState>,
}

pub struct MemoryStore {
    topics: RwLock<HashMap<String, TopicState>>,
    offsets: RwLock<HashMap<(String, String, i32), i64>>,
}

fn gen_topic_id() -> [u8; 16] {
    let counter = TOPIC_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&nanos.to_be_bytes());
    id[8..].copy_from_slice(&counter.to_be_bytes());
    // RFC 4122 v4 variant bits (best effort; deterministic entropy from time/counter)
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    id
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            offsets: RwLock::new(HashMap::new()),
        }
    }

    pub fn create_topic(
        &self,
        name: &str,
        partitions: isize,
        is_internal: bool,
    ) -> Result<TopicInfo, String> {
        if name.is_empty() {
            return Err("topic name must not be empty".to_string());
        }
        let partition_count = if partitions <= 0 { 1 } else { partitions };
        let mut topics = self.topics.write().unwrap();
        if topics.contains_key(name) {
            return Err("topic already exists".to_string());
        }
        let info = TopicInfo {
            name: name.to_string(),
            topic_id: gen_topic_id(),
            partition_count,
            is_internal: is_internal || name.starts_with("__"),
        };
        let state = TopicState {
            info: info.clone(),
            partitions: vec![PartitionState::default(); partition_count as usize],
        };
        topics.insert(name.to_string(), state);
        Ok(info)
    }

    pub fn ensure_topic(&self, name: &str, min_partitions: isize) -> Result<TopicInfo, String> {
        let need = if min_partitions <= 0 {
            1
        } else {
            min_partitions
        };
        {
            let topics = self.topics.read().unwrap();
            if let Some(state) = topics.get(name) {
                if state.info.partition_count >= need {
                    return Ok(state.info.clone());
                }
            }
        }
        let mut topics = self.topics.write().unwrap();
        if let Some(state) = topics.get_mut(name) {
            if state.info.partition_count < need {
                let add = (need - state.info.partition_count) as usize;
                state
                    .partitions
                    .extend(vec![PartitionState::default(); add]);
                state.info.partition_count = need;
            }
            return Ok(state.info.clone());
        }
        let info = TopicInfo {
            name: name.to_string(),
            topic_id: gen_topic_id(),
            partition_count: need,
            is_internal: name.starts_with("__"),
        };
        let state = TopicState {
            info: info.clone(),
            partitions: vec![PartitionState::default(); need as usize],
        };
        topics.insert(name.to_string(), state);
        Ok(info)
    }

    pub fn delete_topic(&self, name: &str) -> Result<(), String> {
        let mut topics = self.topics.write().unwrap();
        if topics.remove(name).is_none() {
            return Err("unknown topic".to_string());
        }
        Ok(())
    }

    pub fn list_topics(&self) -> Vec<TopicInfo> {
        let topics = self.topics.read().unwrap();
        let mut out: Vec<TopicInfo> = topics.values().map(|s| s.info.clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn get_topic(&self, name: &str) -> Option<TopicInfo> {
        let topics = self.topics.read().unwrap();
        topics.get(name).map(|s| s.info.clone())
    }

    pub fn get_topic_by_id(&self, topic_id: &[u8]) -> Option<TopicInfo> {
        let topics = self.topics.read().unwrap();
        topics
            .values()
            .find(|s| s.info.topic_id.as_slice() == topic_id)
            .map(|s| s.info.clone())
    }

    pub fn add_partitions(&self, name: &str, new_count: isize) -> Result<TopicInfo, String> {
        let mut topics = self.topics.write().unwrap();
        let state = topics
            .get_mut(name)
            .ok_or_else(|| "unknown topic".to_string())?;
        if new_count <= state.info.partition_count {
            return Err("new partition count must be greater than current".to_string());
        }
        let add = (new_count - state.info.partition_count) as usize;
        state
            .partitions
            .extend(vec![PartitionState::default(); add]);
        state.info.partition_count = new_count;
        Ok(state.info.clone())
    }

    pub fn append(
        &self,
        topic: &str,
        partition: i32,
        records: &[u8],
    ) -> Result<AppendOutcome, String> {
        if partition < 0 {
            return Err("invalid partition".to_string());
        }
        self.ensure_topic(topic, partition as isize + 1)?;
        let parsed = parse_record_batches(records)?;
        if parsed.is_empty() {
            return Err("empty record batch".to_string());
        }
        let mut topics = self.topics.write().unwrap();
        let state = topics
            .get_mut(topic)
            .ok_or_else(|| "unknown topic".to_string())?;
        let pstate = state
            .partitions
            .get_mut(partition as usize)
            .ok_or_else(|| "unknown partition".to_string())?;
        let base_offset = pstate.next_offset;
        let log_start_offset = pstate.log_start_offset;
        let mut next = pstate.next_offset;
        let mut total_records: isize = 0;
        for mut batch in parsed {
            let base = next;
            batch.data[0..8].copy_from_slice(&base.to_be_bytes());
            let last = base + batch.count - 1;
            next += batch.count;
            total_records += batch.count as isize;
            pstate.batches.push(StoredBatch {
                base_offset: base,
                last_offset: last,
                max_timestamp: batch.max_timestamp,
                data: batch.data,
            });
        }
        pstate.next_offset = next;
        Ok(AppendOutcome {
            base_offset,
            log_append_time: now_millis(),
            log_start_offset,
            record_count: total_records,
        })
    }

    pub fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<FetchOutcome, String> {
        if partition < 0 {
            return Err("invalid partition".to_string());
        }
        let topics = self.topics.read().unwrap();
        let state = topics
            .get(topic)
            .ok_or_else(|| "unknown topic".to_string())?;
        let pstate = state
            .partitions
            .get(partition as usize)
            .ok_or_else(|| "unknown partition".to_string())?;
        let limit = if max_bytes <= 0 {
            i32::MAX as usize
        } else {
            max_bytes as usize
        };
        let mut out = Vec::new();
        for batch in &pstate.batches {
            if batch.last_offset < offset {
                continue;
            }
            if !out.is_empty() && out.len() + batch.data.len() > limit {
                break;
            }
            out.extend_from_slice(&batch.data);
        }
        Ok(FetchOutcome {
            records: out,
            high_watermark: pstate.next_offset,
            last_stable_offset: pstate.next_offset,
            log_start_offset: pstate.log_start_offset,
        })
    }

    /// Returns (timestamp, offset) for ListOffsets.
    pub fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<(i64, i64), String> {
        if partition < 0 {
            return Err("invalid partition".to_string());
        }
        let topics = self.topics.read().unwrap();
        let state = topics
            .get(topic)
            .ok_or_else(|| "unknown topic".to_string())?;
        let pstate = state
            .partitions
            .get(partition as usize)
            .ok_or_else(|| "unknown partition".to_string())?;
        if timestamp == -2 {
            let ts = pstate
                .batches
                .first()
                .map(|b| b.max_timestamp)
                .unwrap_or(-1);
            return Ok((ts, pstate.log_start_offset));
        }
        if timestamp == -1 {
            let ts = pstate.batches.last().map(|b| b.max_timestamp).unwrap_or(-1);
            return Ok((ts, pstate.next_offset));
        }
        for batch in &pstate.batches {
            if batch.max_timestamp >= timestamp {
                return Ok((batch.max_timestamp, batch.base_offset));
            }
        }
        Ok((-1, pstate.next_offset))
    }

    pub fn commit_offset(&self, group_id: &str, topic: &str, partition: i32, offset: i64) {
        self.offsets
            .write()
            .unwrap()
            .insert((group_id.to_string(), topic.to_string(), partition), offset);
    }

    pub fn fetch_offset(&self, group_id: &str, topic: &str, partition: i32) -> Option<i64> {
        self.offsets
            .read()
            .unwrap()
            .get(&(group_id.to_string(), topic.to_string(), partition))
            .copied()
    }

    pub fn list_group_offsets(&self, group_id: &str) -> Vec<(String, i32, i64)> {
        let mut out: Vec<(String, i32, i64)> = self
            .offsets
            .read()
            .unwrap()
            .iter()
            .filter(|((g, _, _), _)| g == group_id)
            .map(|((_, t, p), o)| (t.clone(), *p, *o))
            .collect();
        out.sort();
        out
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

struct ParsedBatch {
    data: Vec<u8>,
    count: i64,
    max_timestamp: i64,
}

fn parse_record_batches(data: &[u8]) -> Result<Vec<ParsedBatch>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        if data.len() - pos < 61 {
            return Err("record batch too short".to_string());
        }
        let batch_len = i32::from_be_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        if batch_len < 49 {
            return Err("invalid record batch length".to_string());
        }
        let total = 12usize
            .checked_add(batch_len as usize)
            .ok_or_else(|| "record batch length overflow".to_string())?;
        if pos + total > data.len() {
            return Err("truncated record batch".to_string());
        }
        let magic = data[pos + 16] as i8;
        if magic != 2 {
            return Err(format!("unsupported record batch magic: {}", magic));
        }
        let last_offset_delta = i32::from_be_bytes(data[pos + 23..pos + 27].try_into().unwrap());
        let max_timestamp = i64::from_be_bytes(data[pos + 35..pos + 43].try_into().unwrap());
        let records_count = i32::from_be_bytes(data[pos + 57..pos + 61].try_into().unwrap());
        let count = std::cmp::max(records_count, last_offset_delta + 1).max(1) as i64;
        out.push(ParsedBatch {
            data: data[pos..pos + total].to_vec(),
            count,
            max_timestamp,
        });
        pos += total;
    }
    Ok(out)
}
