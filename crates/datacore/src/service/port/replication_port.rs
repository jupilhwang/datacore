// @generated from src/service/port/replication_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait ReplicationPort {
    fn start(&mut self) -> Result<(), String>
    where
        Self: Sized;
    fn stop(&mut self) -> Result<(), String>
    where
        Self: Sized;
    fn send_replicate(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
        records_data: Vec<u8>,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn send_flush_ack(&mut self, topic: String, partition: i32, offset: i64) -> Result<(), String>
    where
        Self: Sized;
    fn store_replica_buffer(&mut self, buffer: crate::domain::ReplicaBuffer) -> Result<(), String>
    where
        Self: Sized;
    fn delete_replica_buffer(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn get_all_replica_buffers(&mut self) -> Result<Vec<crate::domain::ReplicaBuffer>, String>
    where
        Self: Sized;
    fn get_stats(&mut self) -> crate::domain::ReplicationStats
    where
        Self: Sized;
    fn update_broker_health(&mut self, broker_id: String, health: crate::domain::ReplicationHealth)
    where
        Self: Sized;
}
