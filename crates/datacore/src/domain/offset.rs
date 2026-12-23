// @generated from src/domain/offset.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct PartitionOffset {
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
}

pub struct OffsetCommit {
    pub group_id: String,
    pub generation_id: isize,
    pub member_id: String,
    pub offsets: Vec<PartitionOffset>,
}

pub struct OffsetFetchResult {
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub metadata: String,
    pub error_code: i16,
}
