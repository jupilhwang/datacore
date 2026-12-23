// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct Record {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
    pub timestamp: i64,
    pub compression_type: u8,
    pub is_control_record: bool,
    pub control_type: ControlRecordType,
    pub producer_id: i64,
    pub producer_epoch: i16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlRecordType {
    none = 0,
    abort = 1,
    commit = 2,
}

#[derive(Clone, Debug)]
pub struct RecordBatch {
    pub base_offset: i64,
    pub partition_leader_epoch: i32,
    pub magic: i8,
    pub crc: u32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub first_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: Vec<Record>,
}

#[derive(Clone, Debug)]
pub struct AppendResult {
    pub base_offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
    pub record_count: isize,
}

#[derive(Clone, Debug)]
pub struct FetchResult {
    pub records: Vec<Record>,
    pub first_offset: i64,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
}
