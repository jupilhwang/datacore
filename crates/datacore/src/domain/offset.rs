// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct PartitionOffset {
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
}

#[derive(Clone, Debug)]
pub struct OffsetCommit {
    pub group_id: String,
    pub generation_id: isize,
    pub member_id: String,
    pub offsets: Vec<PartitionOffset>,
}

#[derive(Clone, Debug)]
pub struct OffsetFetchResult {
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub metadata: String,
    pub error_code: i16,
}
