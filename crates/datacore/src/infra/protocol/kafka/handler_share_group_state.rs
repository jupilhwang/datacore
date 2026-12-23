// Share group state protocol handling.

use crate::infra::protocol::kafka::codec::new_reader;
use crate::infra::protocol::kafka::{
    DeleteShareGroupStateResponse, DeleteShareGroupStateResult, InitializeShareGroupStateResponse,
    InitializeShareGroupStateResult, ReadShareGroupStatePartitionResult,
    ReadShareGroupStateResponse, ReadShareGroupStateTopicResult, StateBatch,
    WriteShareGroupStateResponse, WriteShareGroupStateResult,
};

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_initialize_share_group_state(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req = crate::infra::protocol::kafka::share_group_state_parser::parse_initialize_share_group_state_request(
            new_reader(body), version, true,
        )?;
        let mut results = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            for p in t.partitions {
                let state = crate::domain::SharePartitionState {
                    group_id: req.group_id.clone(),
                    topic_name: topic_name.clone(),
                    partition: p.partition,
                    start_offset: p.start_offset,
                    end_offset: p.start_offset,
                    record_states: std::collections::HashMap::new(),
                    acquired_records: std::collections::HashMap::new(),
                    delivery_counts: std::collections::HashMap::new(),
                    total_acquired: 0,
                    total_acknowledged: 0,
                    total_released: 0,
                    total_rejected: 0,
                };
                let error_code = match self.storage.save_share_partition_state(state) {
                    Ok(()) => 0,
                    Err(_) => -1,
                };
                results.push(InitializeShareGroupStateResult {
                    partition: p.partition,
                    error_code,
                    error_message: String::new(),
                });
            }
        }
        Ok(InitializeShareGroupStateResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_read_share_group_state(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req = crate::infra::protocol::kafka::share_group_state_parser::parse_read_share_group_state_request(
            new_reader(body), version, true,
        )?;
        let mut results = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            let mut partitions = Vec::new();
            for p in t.partitions {
                let state = self.storage.load_share_partition_state(
                    req.group_id.clone(),
                    topic_name.clone(),
                    p.partition,
                );
                let (start_offset, batches) = match state {
                    Some(s) => (s.start_offset, convert_state_to_batches(s)),
                    None => (0, Vec::new()),
                };
                partitions.push(ReadShareGroupStatePartitionResult {
                    partition: p.partition,
                    state_epoch: 0,
                    start_offset,
                    state_batches: batches,
                    error_code: 0,
                    error_message: String::new(),
                });
            }
            results.push(ReadShareGroupStateTopicResult {
                topic_id: t.topic_id,
                partitions,
            });
        }
        Ok(ReadShareGroupStateResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_write_share_group_state(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req = crate::infra::protocol::kafka::share_group_state_parser::parse_write_share_group_state_request(
            new_reader(body), version, true,
        )?;
        let mut results = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            for p in t.partitions {
                let mut state = self
                    .storage
                    .load_share_partition_state(
                        req.group_id.clone(),
                        topic_name.clone(),
                        p.partition,
                    )
                    .unwrap_or_else(|| crate::domain::SharePartitionState {
                        group_id: req.group_id.clone(),
                        topic_name: topic_name.clone(),
                        partition: p.partition,
                        start_offset: p.start_offset,
                        end_offset: p.start_offset,
                        record_states: std::collections::HashMap::new(),
                        acquired_records: std::collections::HashMap::new(),
                        delivery_counts: std::collections::HashMap::new(),
                        total_acquired: 0,
                        total_acknowledged: 0,
                        total_released: 0,
                        total_rejected: 0,
                    });
                state.start_offset = p.start_offset;
                state.end_offset = compute_end_offset(p.state_batches.clone(), p.start_offset);
                for b in &p.state_batches {
                    for off in b.first_offset..=b.last_offset {
                        state.record_states.insert(off, b.delivery_state as u8);
                        state.delivery_counts.insert(off, b.delivery_count as i32);
                    }
                }
                let error_code = match self.storage.save_share_partition_state(state) {
                    Ok(()) => 0,
                    Err(_) => -1,
                };
                results.push(WriteShareGroupStateResult {
                    partition: p.partition,
                    error_code,
                    error_message: String::new(),
                });
            }
        }
        Ok(WriteShareGroupStateResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_delete_share_group_state(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req = crate::infra::protocol::kafka::share_group_state_parser::parse_delete_share_group_state_request(
            new_reader(body), version, true,
        )?;
        let mut results = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            for p in t.partitions {
                let error_code = match self.storage.delete_share_partition_state(
                    req.group_id.clone(),
                    topic_name.clone(),
                    p,
                ) {
                    Ok(()) => 0,
                    Err(_) => -1,
                };
                results.push(DeleteShareGroupStateResult {
                    partition: p,
                    error_code,
                    error_message: String::new(),
                });
            }
        }
        Ok(DeleteShareGroupStateResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
}

pub fn convert_state_to_batches(state: crate::domain::SharePartitionState) -> Vec<StateBatch> {
    let mut offsets: Vec<i64> = state.record_states.keys().copied().collect();
    offsets.sort();
    let mut batches: Vec<StateBatch> = Vec::new();
    for offset in offsets {
        let delivery_state = *state.record_states.get(&offset).unwrap_or(&0) as i8;
        let delivery_count = delivery_count_for_offset(state.clone(), offset);
        if let Some(last) = batches.last_mut() {
            if last.delivery_state == delivery_state && last.last_offset + 1 == offset {
                last.last_offset = offset;
                if delivery_count > last.delivery_count {
                    last.delivery_count = delivery_count;
                }
                continue;
            }
        }
        batches.push(StateBatch {
            first_offset: offset,
            last_offset: offset,
            delivery_state,
            delivery_count,
        });
    }
    batches
}

pub fn delivery_count_for_offset(state: crate::domain::SharePartitionState, offset: i64) -> i16 {
    state.delivery_counts.get(&offset).copied().unwrap_or(0) as i16
}

pub fn compute_end_offset(batches: Vec<StateBatch>, start_offset: i64) -> i64 {
    batches
        .iter()
        .map(|b| b.last_offset + 1)
        .max()
        .unwrap_or(start_offset)
        .max(start_offset)
}
