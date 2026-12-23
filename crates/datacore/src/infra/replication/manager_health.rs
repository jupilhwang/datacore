// Broker health tracking.

use crate::domain::{BrokerRef, ReplicationHealth};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::replication::Manager {
    pub fn update_broker_health(&mut self, broker_id: String, health: ReplicationHealth) {
        self.broker_health.insert(broker_id, health);
    }

    pub fn get_broker_health_snapshot(&mut self) -> HashMap<String, ReplicationHealth> {
        self.broker_health.clone()
    }

    pub fn get_stale_broker_ids(&mut self, threshold_ms: i64) -> Vec<String> {
        let now = now_ms();
        let mut ids: Vec<String> = self
            .broker_health
            .iter()
            .filter(|(_, h)| !h.is_alive || now - h.last_heartbeat > threshold_ms)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn get_dead_broker_addrs(&mut self, id_to_addr: HashMap<String, String>) -> Vec<String> {
        let mut addrs: Vec<String> = self
            .get_stale_broker_ids(self.config.replica_timeout_ms as i64)
            .into_iter()
            .filter_map(|id| id_to_addr.get(&id).cloned())
            .collect();
        addrs.sort();
        addrs
    }

    pub fn get_alive_broker_addrs(&mut self, refs_snapshot: Vec<BrokerRef>) -> Vec<String> {
        let mut addrs: Vec<String> = refs_snapshot
            .into_iter()
            .filter(|r| {
                self.broker_health
                    .get(&r.broker_id)
                    .map(|h| h.is_alive)
                    .unwrap_or(true)
            })
            .map(|r| r.addr)
            .collect();
        addrs.sort();
        addrs
    }

    pub fn get_cluster_broker_refs_snapshot(&mut self) -> Vec<BrokerRef> {
        self.cluster_broker_refs.clone()
    }
}
