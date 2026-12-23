// Replica assignment management.

use crate::domain::ReplicaAssignment;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::replication::Manager {
    pub fn assign_replicas(&mut self, topic: String, partition: i32) -> Result<(), String> {
        let key = format!("{}:{}", topic, partition);
        let refs = self.cluster_broker_refs.clone();
        let alive: Vec<String> = refs
            .iter()
            .filter(|r| {
                self.broker_health
                    .get(&r.broker_id)
                    .map(|h| h.is_alive)
                    .unwrap_or(true)
            })
            .map(|r| r.broker_id.clone())
            .collect();
        let main_broker = if alive.contains(&self.broker_id) || alive.is_empty() {
            self.broker_id.clone()
        } else {
            alive[0].clone()
        };
        let mut replica_brokers = Vec::new();
        for id in alive {
            if id != main_broker
                && replica_brokers.len() < self.config.replica_count.max(0) as usize
            {
                replica_brokers.push(id);
            }
        }
        let assignment = ReplicaAssignment {
            topic,
            partition,
            main_broker,
            replica_brokers,
            assigned_time: now_ms(),
        };
        self.assignments.insert(key, assignment);
        Ok(())
    }

    pub fn get_replica_brokers(&mut self, key: String) -> Result<Vec<String>, String> {
        self.assignments
            .get(&key)
            .map(|a| a.replica_brokers.clone())
            .ok_or_else(|| format!("no assignment for {}", key))
    }

    pub fn get_assignment_leader(&mut self, key: String) -> Result<String, String> {
        self.assignments
            .get(&key)
            .map(|a| a.main_broker.clone())
            .ok_or_else(|| format!("no assignment for {}", key))
    }

    pub fn get_or_create_replica_brokers(
        &mut self,
        key: String,
        topic: String,
        partition: i32,
    ) -> Result<Vec<String>, String> {
        if let Some(a) = self.assignments.get(&key) {
            return Ok(a.replica_brokers.clone());
        }
        self.assign_replicas(topic, partition)?;
        self.get_replica_brokers(key)
    }
}
