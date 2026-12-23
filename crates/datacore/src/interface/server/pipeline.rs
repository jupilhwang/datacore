// Per-connection request pipeline.

use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl RequestPipeline {
    pub fn enqueue(
        &mut self,
        correlation_id: i32,
        api_key: i16,
        api_version: i16,
        data: Vec<u8>,
    ) -> Result<(), String> {
        if self.is_full() {
            return Err("request pipeline is full".to_string());
        }
        if self.pending_idx.contains_key(&correlation_id) {
            return Err("duplicate correlation id".to_string());
        }
        let idx = self.pending.len() as isize;
        self.pending.push(PendingRequest {
            correlation_id,
            api_key,
            api_version,
            received_at: now_ms(),
            request_data: data,
            response_data: Vec::new(),
            completed: false,
            error_msg: String::new(),
        });
        self.pending_idx.insert(correlation_id, idx);
        self.total_enqueued += 1;
        Ok(())
    }
    pub fn complete(&mut self, correlation_id: i32, response: Vec<u8>) -> Result<(), String> {
        let Some(idx) = self.pending_idx.get(&correlation_id).copied() else {
            return Err(format!("unknown correlation id: {}", correlation_id));
        };
        if let Some(req) = self.pending.get_mut(idx as usize) {
            req.response_data = response;
            req.completed = true;
            req.error_msg.clear();
            self.total_completed += 1;
            Ok(())
        } else {
            Err("invalid pipeline index".to_string())
        }
    }
    pub fn complete_with_error(
        &mut self,
        correlation_id: i32,
        err_msg: String,
    ) -> Result<(), String> {
        let Some(idx) = self.pending_idx.get(&correlation_id).copied() else {
            return Err(format!("unknown correlation id: {}", correlation_id));
        };
        if let Some(req) = self.pending.get_mut(idx as usize) {
            req.completed = true;
            req.error_msg = err_msg;
            self.total_completed += 1;
            Ok(())
        } else {
            Err("invalid pipeline index".to_string())
        }
    }
    pub fn get_ready_responses(&mut self) -> Vec<PendingRequest> {
        let mut ready = Vec::new();
        let mut remaining = Vec::new();
        for req in self.pending.drain(..) {
            if req.completed {
                ready.push(req);
            } else {
                remaining.push(req);
            }
        }
        self.pending = remaining;
        self.rebuild_index();
        ready
    }
    fn rebuild_index(&mut self) {
        self.pending_idx = self
            .pending
            .iter()
            .enumerate()
            .map(|(i, r)| (r.correlation_id, i as isize))
            .collect();
    }
    pub fn peek_first(&mut self) -> Option<PendingRequest> {
        self.pending.first().map(|r| PendingRequest {
            correlation_id: r.correlation_id,
            api_key: r.api_key,
            api_version: r.api_version,
            received_at: r.received_at,
            request_data: r.request_data.clone(),
            response_data: r.response_data.clone(),
            completed: r.completed,
            error_msg: r.error_msg.clone(),
        })
    }
    pub fn pending_count(&mut self) -> isize {
        self.pending.len() as isize
    }
    pub fn is_full(&mut self) -> bool {
        self.max_pending > 0 && self.pending.len() as isize >= self.max_pending
    }
    pub fn clear(&mut self) {
        self.pending.clear();
        self.pending_idx.clear();
    }
    pub fn get_stats(&mut self) -> PipelineStats {
        PipelineStats {
            pending_count: self.pending.len() as isize,
            max_pending: self.max_pending,
            total_enqueued: self.total_enqueued,
            total_completed: self.total_completed,
        }
    }
    pub fn oldest_pending_age(&mut self) -> i64 {
        self.pending
            .iter()
            .map(|r| now_ms() - r.received_at)
            .max()
            .unwrap_or(0)
    }
    pub fn has_timed_out(&mut self, timeout_ms: i64) -> bool {
        let now = now_ms();
        self.pending
            .iter()
            .any(|r| now - r.received_at > timeout_ms)
    }
}

#[derive(Clone, Debug)]
pub struct PendingRequest {
    pub correlation_id: i32,
    pub api_key: i16,
    pub api_version: i16,
    pub received_at: i64,
    pub request_data: Vec<u8>,
    pub response_data: Vec<u8>,
    pub completed: bool,
    pub error_msg: String,
}

pub struct RequestPipeline {
    pub pending: Vec<PendingRequest>,
    pub pending_idx: HashMap<i32, isize>,
    pub max_pending: isize,
    pub lock: std::sync::Mutex<()>,
    pub total_enqueued: u64,
    pub total_completed: u64,
}

pub fn new_pipeline(max_pending: isize) -> Box<RequestPipeline> {
    Box::new(RequestPipeline {
        pending: Vec::new(),
        pending_idx: HashMap::new(),
        max_pending: if max_pending > 0 { max_pending } else { 1 },
        lock: std::sync::Mutex::new(()),
        total_enqueued: 0,
        total_completed: 0,
    })
}

#[derive(Clone, Debug)]
pub struct PipelineStats {
    pub pending_count: isize,
    pub max_pending: isize,
    pub total_enqueued: u64,
    pub total_completed: u64,
}
