// DataCore Rust implementation.

pub trait ReplicationPort {
    fn start(&mut self) -> Result<(), String>;
    fn stop(&mut self) -> Result<(), String>;
    fn send_replicate(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
        records_data: Vec<u8>,
    ) -> Result<(), String>;
    fn send_flush_ack(&mut self, topic: String, partition: i32, offset: i64) -> Result<(), String>;
    fn store_replica_buffer(&mut self, buffer: crate::domain::ReplicaBuffer) -> Result<(), String>;
    fn delete_replica_buffer(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String>;
    fn get_all_replica_buffers(&mut self) -> Result<Vec<crate::domain::ReplicaBuffer>, String>;
    fn get_stats(&mut self) -> crate::domain::ReplicationStats;
    fn update_broker_health(&mut self, broker_id: String, health: crate::domain::ReplicationHealth);
}
