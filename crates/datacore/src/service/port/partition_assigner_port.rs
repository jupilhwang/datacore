// @generated from src/service/port/partition_assigner_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait PartitionAssignerPort {
    fn get_partition_leader(&mut self, topic_name: String, partition: i32) -> Result<i32, String>
    where
        Self: Sized;
    fn assign_partitions(
        &mut self,
        topic_name: String,
        partition_count: isize,
        brokers: Vec<crate::domain::BrokerInfo>,
    ) -> Result<Vec<crate::domain::PartitionAssignment>, String>
    where
        Self: Sized;
}
