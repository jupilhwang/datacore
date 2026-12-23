// Replication manager coordinating client/server and replica buffers.

use crate::domain::{ReplicaBuffer, ReplicationMessage, ReplicationType};
use std::sync::atomic::{AtomicU64, Ordering};

static REPLICATION_CORRELATION: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn next_correlation_id() -> String {
    let c = REPLICATION_CORRELATION.fetch_add(1, Ordering::Relaxed);
    format!("repl-{}-{}", now_ms(), c)
}

impl Manager {
    pub fn start(&mut self) -> Result<(), String> {
        self.running_flag = 1;
        self.start_workers();
        self.server.start()?;
        Ok(())
    }

    pub fn stop(&mut self) -> Result<(), String> {
        self.stop_workers();
        self.running_flag = 0;
        let _ = self.server.stop();
        self.client.close();
        Ok(())
    }

    fn broker_addr_for(&self, broker_id: &str) -> Option<String> {
        self.cluster_broker_refs
            .iter()
            .find(|r| r.broker_id == broker_id)
            .map(|r| r.addr.clone())
    }

    pub fn send_replicate(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
        records_data: Vec<u8>,
    ) -> Result<(), String> {
        let key = format!("{}:{}", topic, partition);
        let replicas = self.get_or_create_replica_brokers(key.clone(), topic.clone(), partition)?;
        let msg = ReplicationMessage {
            msg_type: ReplicationType::replicate,
            correlation_id: next_correlation_id(),
            sender_id: self.broker_id.clone(),
            timestamp: now_ms(),
            topic: topic.clone(),
            partition,
            offset,
            records_data: records_data.clone(),
            success: false,
            error_msg: String::new(),
        };
        self.store_replica_buffer(ReplicaBuffer {
            topic: topic.clone(),
            partition,
            offset,
            records_data,
            timestamp: now_ms(),
        })?;
        if replicas.is_empty() {
            return Ok(());
        }
        let mut last_err = String::new();
        let mut delivered = false;
        for replica in replicas {
            let Some(addr) = self.broker_addr_for(&replica) else {
                continue;
            };
            match self
                .client
                .send_with_retry(addr, msg.clone(), self.config.retry_count)
            {
                Ok(resp) => {
                    if resp.success {
                        delivered = true;
                        self.record_stats_ack();
                        let _ = self.delete_replica_buffer(topic.clone(), partition, offset);
                        self.record_partition_acked(
                            key.clone(),
                            topic.clone(),
                            partition,
                            (now_ms() - msg.timestamp) as f64,
                        );
                    }
                }
                Err(e) => last_err = e,
            }
        }
        if delivered {
            self.record_stats_replicate();
            self.record_partition_sent(key, topic, partition, msg.records_data.len() as i64);
            Ok(())
        } else if last_err.is_empty() {
            Ok(())
        } else {
            self.record_stats_retry_exhausted();
            Err(last_err)
        }
    }

    pub fn send_replicate_async(&mut self, broker_addr: String, msg: ReplicationMessage) {
        self.client.send_async(broker_addr, msg);
    }

    pub fn send_flush_ack(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String> {
        let key = format!("{}:{}", topic, partition);
        let leader = self
            .get_assignment_leader(key)
            .unwrap_or_else(|_| self.broker_id.clone());
        let msg = ReplicationMessage {
            msg_type: ReplicationType::flush_ack,
            correlation_id: next_correlation_id(),
            sender_id: self.broker_id.clone(),
            timestamp: now_ms(),
            topic: topic.clone(),
            partition,
            offset,
            records_data: Vec::new(),
            success: true,
            error_msg: String::new(),
        };
        if let Some(addr) = self.broker_addr_for(&leader) {
            let _ = self
                .client
                .send_with_retry(addr, msg, self.config.retry_count);
        }
        self.record_stats_flush_ack();
        Ok(())
    }

    pub fn recover_replica(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String> {
        let key = format!("{}:{}", topic, partition);
        let buffers: Vec<ReplicaBuffer> = self
            .replica_buffers
            .get(&key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|b| b.offset >= offset)
            .collect();
        for b in buffers {
            self.send_replicate(b.topic.clone(), b.partition, b.offset, b.records_data)?;
        }
        Ok(())
    }

    pub fn create_handler(&mut self) -> crate::infra::replication::MessageHandler {
        Box::new(|msg: ReplicationMessage| {
            let mut resp = msg.clone();
            resp.msg_type = match msg.msg_type {
                ReplicationType::replicate => ReplicationType::replicate_ack,
                ReplicationType::replicate_ack => ReplicationType::replicate_ack,
                ReplicationType::flush_ack => ReplicationType::flush_ack,
                ReplicationType::heartbeat => ReplicationType::heartbeat,
                ReplicationType::recover => ReplicationType::replicate_ack,
            };
            resp.success = true;
            resp.error_msg = String::new();
            resp.timestamp = now_ms();
            Ok(resp)
        })
    }
}

pub struct Manager {
    pub broker_id: String,
    pub config: crate::domain::ReplicationConfig,
    pub binary_protocol: crate::infra::replication::BinaryProtocol,
    pub server: Box<crate::infra::replication::Server>,
    pub client: Box<crate::infra::replication::Client>,
    pub replica_buffers: std::collections::HashMap<String, Vec<crate::domain::ReplicaBuffer>>,
    pub assignments: std::collections::HashMap<String, crate::domain::ReplicaAssignment>,
    pub broker_health: std::collections::HashMap<String, crate::domain::ReplicationHealth>,
    pub stats: crate::domain::ReplicationStats,
    pub metrics: crate::domain::ReplicationMetrics,
    pub total_buffer_bytes: i64,
    pub replica_buffers_lock: std::sync::Mutex<()>,
    pub assignments_lock: std::sync::Mutex<()>,
    pub broker_health_lock: std::sync::Mutex<()>,
    pub stats_lock: std::sync::Mutex<()>,
    pub metrics_lock: std::sync::Mutex<()>,
    pub partition_metrics: std::collections::HashMap<String, crate::domain::PartitionMetrics>,
    pub partition_metrics_lock: std::sync::Mutex<()>,
    pub cluster_broker_refs: Vec<crate::domain::BrokerRef>,
    pub cluster_broker_refs_lock: std::sync::Mutex<()>,
    pub logger: Box<crate::infra::observability::Logger>,
    pub running_flag: i64,
}

impl crate::service::port::ReplicationPort for Manager {
    fn start(&mut self) -> Result<(), String> {
        Manager::start(self)
    }
    fn stop(&mut self) -> Result<(), String> {
        Manager::stop(self)
    }
    fn send_replicate(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
        records_data: Vec<u8>,
    ) -> Result<(), String> {
        Manager::send_replicate(self, topic, partition, offset, records_data)
    }
    fn send_flush_ack(&mut self, topic: String, partition: i32, offset: i64) -> Result<(), String> {
        Manager::send_flush_ack(self, topic, partition, offset)
    }
    fn store_replica_buffer(&mut self, buffer: ReplicaBuffer) -> Result<(), String> {
        Manager::store_replica_buffer(self, buffer)
    }
    fn delete_replica_buffer(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String> {
        Manager::delete_replica_buffer(self, topic, partition, offset)
    }
    fn get_all_replica_buffers(&mut self) -> Result<Vec<ReplicaBuffer>, String> {
        Manager::get_all_replica_buffers(self)
    }
    fn get_stats(&mut self) -> crate::domain::ReplicationStats {
        Manager::get_stats(self)
    }
    fn update_broker_health(
        &mut self,
        broker_id: String,
        health: crate::domain::ReplicationHealth,
    ) {
        Manager::update_broker_health(self, broker_id, health)
    }
}
