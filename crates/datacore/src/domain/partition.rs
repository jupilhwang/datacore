// @generated from src/domain/partition.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct Partition {
    pub topic: String,
    pub index: isize,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
}

pub struct PartitionInfo {
    pub topic: String,
    pub partition: isize,
    pub earliest_offset: i64,
    pub latest_offset: i64,
    pub high_watermark: i64,
}

pub struct TopicPartition {
    pub topic: String,
    pub partition: isize,
}
