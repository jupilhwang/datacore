// PostgreSQL record storage operations.

use super::adapter::{now_millis, pg_state, record_from_json, record_to_json};
use serde_json::Value;

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn inc_append(&mut self, record_count: i64) {
        self.metrics.append_count += 1;
        self.metrics.append_record_count += record_count;
        self.metrics.query_count += 1;
    }
    pub fn inc_append_query(&mut self, elapsed_ms: i64) {
        self.metrics.query_total_ms += elapsed_ms;
    }
    pub fn inc_fetch(&mut self) {
        self.metrics.fetch_count += 1;
        self.metrics.query_count += 1;
    }
    pub fn inc_fetch_done(&mut self, record_count: i64, elapsed_ms: i64) {
        self.metrics.fetch_record_count += record_count;
        self.metrics.query_total_ms += elapsed_ms;
    }
    pub fn build_record_insert_params(
        &self,
        topic_name: String,
        partition: isize,
        start_offset: i64,
        records: Vec<crate::domain::Record>,
        default_time: i64,
    ) -> Vec<String> {
        records
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let ts = if r.timestamp > 0 {
                    r.timestamp
                } else {
                    default_time
                };
                format!(
                    "{},{},{},{},{}",
                    topic_name,
                    partition,
                    start_offset + i as i64,
                    ts,
                    r.value.len()
                )
            })
            .collect()
    }
    pub fn decode_record_rows(&self, rows: Vec<Value>) -> Vec<crate::domain::Record> {
        rows.into_iter().map(|r| record_from_json(&r)).collect()
    }
    pub fn append(
        &mut self,
        topic_name: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        _required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        let partition_count = {
            let state = pg_state(&mut self.pool);
            state
                .get("topics")
                .and_then(|x| x.as_object())
                .and_then(|o| o.get(&topic_name))
                .and_then(|t| t.get("partition_count"))
                .and_then(|x| x.as_i64())
                .unwrap_or(-1)
        };
        if partition_count < 0 || partition >= partition_count as isize {
            self.inc_error();
            return Err("unknown topic or partition".to_string());
        }
        let now = now_millis();
        let key = format!("{}:{}", topic_name, partition);
        let base_offset;
        let count = records.len() as isize;
        {
            let state = pg_state(&mut self.pool);
            let recs = state.get_mut("records").unwrap().as_object_mut().unwrap();
            let arr = recs.entry(key).or_insert_with(|| Value::Array(Vec::new()));
            let arr = arr.as_array_mut().unwrap();
            base_offset = arr.len() as i64;
            for mut r in records {
                if r.timestamp <= 0 {
                    r.timestamp = now;
                }
                arr.push(record_to_json(&r));
            }
        }
        self.inc_append(count as i64);
        Ok(crate::domain::AppendResult {
            base_offset,
            log_append_time: now,
            log_start_offset: 0,
            record_count: count,
        })
    }
    pub fn fetch(
        &mut self,
        topic_name: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        let key = format!("{}:{}", topic_name, partition);
        let records = {
            let state = pg_state(&mut self.pool);
            state
                .get("records")
                .and_then(|x| x.as_object())
                .and_then(|o| o.get(&key))
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default()
        };
        let hwm = records.len() as i64;
        let start = offset.max(0) as usize;
        let mut out = Vec::new();
        let mut bytes = 0isize;
        for v in records.iter().skip(start) {
            let r = record_from_json(v);
            let size = (r.key.len() + r.value.len()) as isize;
            if max_bytes > 0 && bytes + size > max_bytes && !out.is_empty() {
                break;
            }
            bytes += size;
            out.push(r);
        }
        self.inc_fetch();
        self.inc_fetch_done(out.len() as i64, 0);
        Ok(crate::domain::FetchResult {
            records: out,
            first_offset: start as i64,
            high_watermark: hwm,
            last_stable_offset: hwm,
            log_start_offset: 0,
        })
    }
    pub fn delete_records(
        &mut self,
        topic_name: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        let key = format!("{}:{}", topic_name, partition);
        let state = pg_state(&mut self.pool);
        if let Some(arr) = state
            .get_mut("records")
            .and_then(|x| x.as_object_mut())
            .and_then(|o| o.get_mut(&key))
            .and_then(|v| v.as_array_mut())
        {
            let n = (before_offset.max(0) as usize).min(arr.len());
            arr.drain(0..n);
        }
        Ok(())
    }
    pub fn get_partition_info(
        &mut self,
        topic_name: String,
        partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        let key = format!("{}:{}", topic_name, partition);
        let state = pg_state(&mut self.pool);
        let topic_exists = state
            .get("topics")
            .and_then(|x| x.as_object())
            .map(|o| o.contains_key(&topic_name))
            .unwrap_or(false);
        if !topic_exists {
            return Err("unknown topic".to_string());
        }
        let len = state
            .get("records")
            .and_then(|x| x.as_object())
            .and_then(|o| o.get(&key))
            .and_then(|v| v.as_array())
            .map(|a| a.len() as i64)
            .unwrap_or(0);
        Ok(crate::domain::PartitionInfo {
            topic: topic_name,
            partition,
            earliest_offset: 0,
            latest_offset: len,
            high_watermark: len,
        })
    }
}
