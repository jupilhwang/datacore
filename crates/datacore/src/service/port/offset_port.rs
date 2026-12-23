// @generated from src/service/port/offset_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct OffsetCommitRequest {
    pub group_id: String,
    pub offsets: Vec<crate::domain::PartitionOffset>,
}

pub struct OffsetCommitResult {
    pub topic: String,
    pub partition: isize,
    pub error_code: i16,
    pub error_message: String,
}

pub struct OffsetCommitResponse {
    pub results: Vec<OffsetCommitResult>,
}

pub struct OffsetFetchRequest {
    pub group_id: String,
    pub partitions: Vec<crate::domain::TopicPartition>,
    pub require_stable: bool,
}

pub struct OffsetFetchResult {
    pub topic: String,
    pub topic_id: Option<Vec<u8>>,
    pub partition: isize,
    pub committed_offset: i64,
    pub committed_leader_epoch: i32,
    pub metadata: String,
    pub error_code: i16,
}

pub struct OffsetFetchResponse {
    pub results: Vec<OffsetFetchResult>,
    pub error_code: i16,
}

pub trait OffsetManagerPort {
    fn commit_offsets(&mut self, req: OffsetCommitRequest) -> Result<OffsetCommitResponse, String>
    where
        Self: Sized;
    fn fetch_offsets(&mut self, req: OffsetFetchRequest) -> Result<OffsetFetchResponse, String>
    where
        Self: Sized;
}
