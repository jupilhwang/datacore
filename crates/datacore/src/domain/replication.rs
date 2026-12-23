// DataCore Rust implementation.

impl ReplicationMetrics {
    pub fn record_bytes_in(&mut self, bytes: i64) {
        self.window_bytes_in += bytes;
        self.window_messages_in += 1;
    }
    pub fn record_bytes_out(&mut self, bytes: i64) {
        self.window_bytes_out += bytes;
        self.window_messages_out += 1;
    }
    pub fn record_lag_sample(&mut self, lag_ms: f64) {
        let idx = self.lag_sample_head as usize;
        if idx < self.lag_samples.len() {
            self.lag_samples[idx] = lag_ms;
        }
        self.lag_sample_head = (self.lag_sample_head + 1) % rolling_window_size as isize;
        if !self.lag_sample_full && self.lag_sample_head == 0 {
            self.lag_sample_full = true;
        }
    }
    pub fn recalculate_lag_stats(&mut self) {
        let n = if self.lag_sample_full {
            rolling_window_size as usize
        } else {
            self.lag_sample_head as usize
        };
        if n == 0 {
            self.avg_replication_lag_ms = 0.0;
            self.max_replication_lag_ms = 0.0;
            self.p95_replication_lag_ms = 0.0;
            self.p99_replication_lag_ms = 0.0;
            return;
        }
        let mut sorted: Vec<f64> = self.lag_samples.iter().take(n).copied().collect();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let sum: f64 = sorted.iter().sum();
        let max_val = sorted.last().copied().unwrap_or(0.0);
        self.avg_replication_lag_ms = sum / n as f64;
        self.max_replication_lag_ms = max_val;
        self.p95_replication_lag_ms = percentile_from_sorted(sorted.clone(), 0.95);
        self.p99_replication_lag_ms = percentile_from_sorted(sorted, 0.99);
    }
    pub fn increment_pending(&mut self) {
        self.pending_requests += 1;
    }
    pub fn decrement_pending(&mut self) {
        if self.pending_requests > 0 {
            self.pending_requests -= 1;
        }
    }
    pub fn record_failed_request(&mut self) {
        self.failed_requests += 1;
    }
    pub fn record_retried_request(&mut self) {
        self.retried_requests += 1;
    }
    pub fn set_active_connections(&mut self, count: i64) {
        self.active_connections = count;
    }
    pub fn record_connection_error(&mut self) {
        self.connection_errors += 1;
    }
    pub fn record_reconnection(&mut self) {
        self.reconnection_count += 1;
    }
    pub fn flush_rates(&mut self) {
        let now = now_millis();
        let elapsed_ms = now - self.window_start_time;
        if elapsed_ms > 0 {
            let elapsed_sec = elapsed_ms as f64 / 1000.0;
            self.bytes_in_per_sec = self.window_bytes_in as f64 / elapsed_sec;
            self.bytes_out_per_sec = self.window_bytes_out as f64 / elapsed_sec;
            self.messages_in_per_sec = self.window_messages_in as f64 / elapsed_sec;
            self.messages_out_per_sec = self.window_messages_out as f64 / elapsed_sec;
        }
        self.window_start_time = now;
        self.window_bytes_in = 0;
        self.window_bytes_out = 0;
        self.window_messages_in = 0;
        self.window_messages_out = 0;
    }
    pub fn snapshot(&mut self) -> ReplicationMetricsSnapshot {
        self.recalculate_lag_stats();
        ReplicationMetricsSnapshot {
            bytes_in_per_sec: self.bytes_in_per_sec,
            bytes_out_per_sec: self.bytes_out_per_sec,
            messages_in_per_sec: self.messages_in_per_sec,
            messages_out_per_sec: self.messages_out_per_sec,
            avg_replication_lag_ms: self.avg_replication_lag_ms,
            max_replication_lag_ms: self.max_replication_lag_ms,
            p95_replication_lag_ms: self.p95_replication_lag_ms,
            p99_replication_lag_ms: self.p99_replication_lag_ms,
            pending_requests: self.pending_requests,
            failed_requests: self.failed_requests,
            retried_requests: self.retried_requests,
            active_connections: self.active_connections,
            connection_errors: self.connection_errors,
            reconnection_count: self.reconnection_count,
        }
    }
    pub fn reset_counters(&mut self) {
        let now = now_millis();
        self.bytes_in_per_sec = 0.0;
        self.bytes_out_per_sec = 0.0;
        self.messages_in_per_sec = 0.0;
        self.messages_out_per_sec = 0.0;
        self.failed_requests = 0;
        self.retried_requests = 0;
        self.connection_errors = 0;
        self.reconnection_count = 0;
        self.window_start_time = now;
        self.window_bytes_in = 0;
        self.window_bytes_out = 0;
        self.window_messages_in = 0;
        self.window_messages_out = 0;
    }
}

impl PartitionMetrics {
    pub fn record_sent(&mut self, bytes: i64) {
        self.bytes_replicated += bytes;
        self.messages_sent += 1;
    }
    pub fn record_acked(&mut self) {
        self.messages_acked += 1;
    }
    pub fn record_lag(&mut self, lag_ms: f64) {
        let idx = self.lag_sample_head as usize;
        if idx < self.lag_samples.len() {
            self.lag_samples[idx] = lag_ms;
        }
        self.lag_sample_head = (self.lag_sample_head + 1) % rolling_window_size as isize;
        if !self.lag_sample_full && self.lag_sample_head == 0 {
            self.lag_sample_full = true;
        }
    }
    pub fn avg_lag_ms(&mut self) -> f64 {
        let n = if self.lag_sample_full {
            rolling_window_size as usize
        } else {
            self.lag_sample_head as usize
        };
        if n == 0 {
            return 0.0;
        }
        let sum: f64 = self.lag_samples.iter().take(n).sum();
        sum / n as f64
    }
}

impl ReplicationConfig {
    pub fn default(&self) -> ReplicationConfig {
        ReplicationConfig {
            enabled: false,
            replication_port: 9094,
            replica_count: 2,
            replica_timeout_ms: 5000,
            heartbeat_interval_ms: 3000,
            reassignment_interval_ms: 30000,
            orphan_cleanup_interval_ms: 60000,
            retry_count: 3,
            replica_buffer_ttl_ms: 60000,
            max_replica_buffer_size_bytes: 0,
        }
    }
}

impl ReplicationStats {
    pub fn record_replicate(&mut self) {
        self.total_replicated += 1;
    }
    pub fn record_ack(&mut self) {
        self.total_ack_received += 1;
    }
    pub fn record_flush_ack(&mut self) {
        self.total_flush_ack_sent += 1;
    }
    pub fn record_orphan_cleanup(&mut self) {
        self.total_orphans_cleaned += 1;
    }
    pub fn update_heartbeat(&mut self) {
        self.last_heartbeat_time = now_millis();
    }
    pub fn record_retry_exhausted(&mut self) {
        self.total_retry_exhausted += 1;
    }
    pub fn record_ttl_dropped(&mut self, count: i64) {
        self.total_ttl_dropped += count;
    }
    pub fn record_buffer_overflow(&mut self) {
        self.total_buffer_overflow += 1;
    }
}

#[derive(Clone, Debug)]
pub struct BrokerRef {
    pub broker_id: String,
    pub addr: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicationType {
    replicate,
    replicate_ack,
    flush_ack,
    heartbeat,
    recover,
}

#[derive(Clone, Debug)]
pub struct ReplicationMessage {
    pub msg_type: ReplicationType,
    pub correlation_id: String,
    pub sender_id: String,
    pub timestamp: i64,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub records_data: Vec<u8>,
    pub success: bool,
    pub error_msg: String,
}

#[derive(Clone, Debug)]
pub struct ReplicaBuffer {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub records_data: Vec<u8>,
    pub timestamp: i64,
}

#[derive(Clone, Debug)]
pub struct ReplicationConfig {
    pub enabled: bool,
    pub replication_port: isize,
    pub replica_count: isize,
    pub replica_timeout_ms: isize,
    pub heartbeat_interval_ms: isize,
    pub reassignment_interval_ms: isize,
    pub orphan_cleanup_interval_ms: isize,
    pub retry_count: isize,
    pub replica_buffer_ttl_ms: i64,
    pub max_replica_buffer_size_bytes: i64,
}

#[derive(Clone, Debug)]
pub struct ReplicationStats {
    pub total_replicated: i64,
    pub total_ack_received: i64,
    pub total_flush_ack_sent: i64,
    pub total_orphans_cleaned: i64,
    pub last_heartbeat_time: i64,
    pub replica_lag_ms: i64,
    pub total_retry_exhausted: i64,
    pub total_ttl_dropped: i64,
    pub total_buffer_overflow: i64,
}

pub const rolling_window_size: i64 = 1024;

#[derive(Clone, Debug)]
pub struct ReplicationMetrics {
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
    pub messages_in_per_sec: f64,
    pub messages_out_per_sec: f64,
    pub avg_replication_lag_ms: f64,
    pub max_replication_lag_ms: f64,
    pub p95_replication_lag_ms: f64,
    pub p99_replication_lag_ms: f64,
    pub pending_requests: i64,
    pub failed_requests: i64,
    pub retried_requests: i64,
    pub active_connections: i64,
    pub connection_errors: i64,
    pub reconnection_count: i64,
    pub window_start_time: i64,
    pub window_bytes_in: i64,
    pub window_bytes_out: i64,
    pub window_messages_in: i64,
    pub window_messages_out: i64,
    pub lag_samples: Vec<f64>,
    pub lag_sample_head: isize,
    pub lag_sample_full: bool,
}

pub fn new_replication_metrics() -> ReplicationMetrics {
    ReplicationMetrics {
        bytes_in_per_sec: 0.0,
        bytes_out_per_sec: 0.0,
        messages_in_per_sec: 0.0,
        messages_out_per_sec: 0.0,
        avg_replication_lag_ms: 0.0,
        max_replication_lag_ms: 0.0,
        p95_replication_lag_ms: 0.0,
        p99_replication_lag_ms: 0.0,
        pending_requests: 0,
        failed_requests: 0,
        retried_requests: 0,
        active_connections: 0,
        connection_errors: 0,
        reconnection_count: 0,
        window_start_time: now_millis(),
        window_bytes_in: 0,
        window_bytes_out: 0,
        window_messages_in: 0,
        window_messages_out: 0,
        lag_samples: vec![0.0; rolling_window_size as usize],
        lag_sample_head: 0,
        lag_sample_full: false,
    }
}

pub fn percentile_from_sorted(sorted: Vec<f64>, p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p) as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[derive(Clone, Debug)]
pub struct ReplicationMetricsSnapshot {
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
    pub messages_in_per_sec: f64,
    pub messages_out_per_sec: f64,
    pub avg_replication_lag_ms: f64,
    pub max_replication_lag_ms: f64,
    pub p95_replication_lag_ms: f64,
    pub p99_replication_lag_ms: f64,
    pub pending_requests: i64,
    pub failed_requests: i64,
    pub retried_requests: i64,
    pub active_connections: i64,
    pub connection_errors: i64,
    pub reconnection_count: i64,
}

#[derive(Clone, Debug)]
pub struct PartitionMetrics {
    pub topic: String,
    pub partition: i32,
    pub bytes_replicated: i64,
    pub messages_sent: i64,
    pub messages_acked: i64,
    pub lag_samples: Vec<f64>,
    pub lag_sample_head: isize,
    pub lag_sample_full: bool,
}

pub fn new_partition_metrics(topic: String, partition: i32) -> PartitionMetrics {
    PartitionMetrics {
        topic,
        partition,
        bytes_replicated: 0,
        messages_sent: 0,
        messages_acked: 0,
        lag_samples: vec![0.0; rolling_window_size as usize],
        lag_sample_head: 0,
        lag_sample_full: false,
    }
}

#[derive(Clone, Debug)]
pub struct ReplicaAssignment {
    pub topic: String,
    pub partition: i32,
    pub main_broker: String,
    pub replica_brokers: Vec<String>,
    pub assigned_time: i64,
}

#[derive(Clone, Debug)]
pub struct ReplicationHealth {
    pub broker_id: String,
    pub is_alive: bool,
    pub last_heartbeat: i64,
    pub lag_ms: i64,
    pub pending_count: isize,
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
