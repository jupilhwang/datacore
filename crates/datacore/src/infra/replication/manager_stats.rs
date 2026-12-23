// Replication stats and metrics.

use crate::domain::{
    new_partition_metrics, PartitionMetrics, ReplicationMetricsSnapshot, ReplicationStats,
};

impl crate::infra::replication::Manager {
    pub fn get_stats(&mut self) -> ReplicationStats {
        self.stats.clone()
    }

    pub fn get_metrics(&mut self) -> ReplicationMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn get_partition_metrics(&mut self) -> std::collections::HashMap<String, PartitionMetrics> {
        self.partition_metrics.clone()
    }

    pub fn flush_metrics_rates(&mut self) {
        self.metrics.flush_rates();
    }

    pub fn record_stats_replicate(&mut self) {
        self.stats.record_replicate();
    }

    pub fn record_stats_ack(&mut self) {
        self.stats.record_ack();
    }

    pub fn record_stats_flush_ack(&mut self) {
        self.stats.record_flush_ack();
    }

    pub fn record_stats_retry_exhausted(&mut self) {
        self.stats.record_retry_exhausted();
    }

    pub fn record_stats_heartbeat(&mut self) {
        self.stats.update_heartbeat();
    }

    pub fn record_stats_orphans_cleaned(&mut self, count: isize) {
        self.stats.total_orphans_cleaned += count as i64;
    }

    pub fn record_stats_ttl_dropped(&mut self, count: i64) {
        self.stats.record_ttl_dropped(count);
    }

    pub fn record_stats_buffer_overflow(&mut self) {
        self.stats.record_buffer_overflow();
    }

    pub fn record_partition_sent(
        &mut self,
        key: String,
        topic: String,
        partition: i32,
        bytes: i64,
    ) {
        let m = self
            .partition_metrics
            .entry(key)
            .or_insert_with(|| new_partition_metrics(topic, partition));
        m.record_sent(bytes);
        self.metrics.record_bytes_out(bytes);
    }

    pub fn record_partition_acked(
        &mut self,
        key: String,
        topic: String,
        partition: i32,
        lag_ms: f64,
    ) {
        let m = self
            .partition_metrics
            .entry(key)
            .or_insert_with(|| new_partition_metrics(topic, partition));
        m.record_acked();
        m.record_lag(lag_ms);
        self.metrics.record_lag_sample(lag_ms);
    }
}
