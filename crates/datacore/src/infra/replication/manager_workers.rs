// Background replication workers.

use crate::domain::{BrokerRef, ReplicationHealth};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::replication::Manager {
    pub fn update_cluster_broker_refs(&mut self, refs: Vec<BrokerRef>) {
        self.cluster_broker_refs = refs;
    }

    pub fn start_workers(&mut self) {
        self.running_flag = 1;
    }

    pub fn stop_workers(&mut self) {
        self.running_flag = 0;
    }

    pub fn heartbeat_worker(&mut self) {
        if self.running_flag == 0 {
            return;
        }
        let now = now_ms();
        let refs = self.cluster_broker_refs.clone();
        for r in refs {
            let health =
                self.broker_health
                    .entry(r.broker_id.clone())
                    .or_insert(ReplicationHealth {
                        broker_id: r.broker_id,
                        is_alive: true,
                        last_heartbeat: now,
                        lag_ms: 0,
                        pending_count: 0,
                    });
            health.is_alive = true;
            health.last_heartbeat = now;
        }
        self.record_stats_heartbeat();
    }

    pub fn orphan_cleanup_worker(&mut self) {
        if self.running_flag == 0 {
            return;
        }
        let now = now_ms();
        let ttl = self.config.replica_buffer_ttl_ms;
        let mut dropped = 0i64;
        let mut removed_bytes = 0i64;
        for list in self.replica_buffers.values_mut() {
            let before = list.len();
            list.retain(|b| {
                let keep = ttl <= 0 || now - b.timestamp <= ttl;
                if !keep {
                    dropped += 1;
                    removed_bytes += b.records_data.len() as i64;
                }
                keep
            });
            let _ = before;
        }
        self.replica_buffers.retain(|_, v| !v.is_empty());
        self.total_buffer_bytes = (self.total_buffer_bytes - removed_bytes).max(0);
        if dropped > 0 {
            self.record_stats_ttl_dropped(dropped);
            self.record_stats_orphans_cleaned(dropped as isize);
        }
    }

    pub fn reassignment_worker(&mut self) {
        if self.running_flag == 0 {
            return;
        }
        let assignments: Vec<(String, String, i32)> = self
            .assignments
            .iter()
            .map(|(k, a)| (k.clone(), a.topic.clone(), a.partition))
            .collect();
        for (key, topic, partition) in assignments {
            let needs_reassign = self
                .assignments
                .get(&key)
                .map(|a| {
                    let main_alive = self
                        .broker_health
                        .get(&a.main_broker)
                        .map(|h| h.is_alive)
                        .unwrap_or(true);
                    !main_alive
                })
                .unwrap_or(false);
            if needs_reassign {
                let _ = self.assign_replicas(topic, partition);
            }
        }
    }
}
