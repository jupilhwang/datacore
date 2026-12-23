// Broker heartbeat worker.

use crate::domain::{BrokerHeartbeat, BrokerLoad, BrokerStatus};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::service::cluster::BrokerRegistry {
    pub fn send_heartbeat(&mut self, load: BrokerLoad) -> Result<(), String> {
        let now = now_ms();
        self.local_broker.last_heartbeat = now;
        self.local_broker.status = BrokerStatus::active;
        self.brokers
            .insert(self.local_broker.broker_id, self.local_broker.clone());
        if let Some(lifecycle) = self.lifecycle_port.as_mut() {
            lifecycle.update_broker_heartbeat(BrokerHeartbeat {
                broker_id: self.local_broker.broker_id,
                timestamp: now,
                current_load: load,
                wants_shutdown: false,
            })?;
        }
        Ok(())
    }

    pub fn check_expired_brokers(&mut self) -> Result<Vec<i32>, String> {
        let now = now_ms();
        let timeout = self.config.broker_session_timeout_ms as i64;
        let local_id = self.local_broker.broker_id;
        let expired: Vec<i32> = self
            .brokers
            .values()
            .filter(|b| {
                b.broker_id != local_id
                    && b.status == BrokerStatus::active
                    && now - b.last_heartbeat > timeout
            })
            .map(|b| b.broker_id)
            .collect();
        let mut removed = Vec::new();
        for id in &expired {
            if let Some(b) = self.brokers.get_mut(id) {
                b.status = BrokerStatus::dead;
                removed.push(b.clone());
            }
            if let Some(health) = self.health_port.as_mut() {
                let _ = health.mark_broker_dead(*id);
            }
        }
        if !removed.is_empty() {
            let changes = crate::service::cluster::BrokerChanges {
                reason: "heartbeat_expired".to_string(),
                added: Vec::new(),
                removed,
            };
            self.on_broker_change(changes)?;
        }
        Ok(expired)
    }

    pub fn start_heartbeat_worker(&mut self) {
        self.running = true;
        self.heartbeat_loop();
    }

    pub fn stop_heartbeat_worker(&mut self) {
        self.running = false;
    }

    pub fn heartbeat_loop(&mut self) {
        if !self.running {
            return;
        }
        let load = if let Some(provider) = self.metrics_provider.as_ref() {
            provider()
        } else {
            BrokerLoad {
                connections: 0,
                requests_per_sec: 0.0,
                bytes_in_per_sec: 0.0,
                bytes_out_per_sec: 0.0,
                cpu_percent: 0.0,
                memory_percent: 0.0,
            }
        };
        let _ = self.send_heartbeat(load);
        let _ = self.check_expired_brokers();
    }
}
