// @generated from src/service/broker/fetch.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl FetchUseCase {
    pub fn execute(&mut self, req: FetchRequest) -> FetchResponse {
        todo!()
    }
    pub fn execute_sequential(&mut self, req: FetchRequest) -> FetchResponse {
        todo!()
    }
    pub fn execute_parallel(&mut self, req: FetchRequest) -> FetchResponse {
        todo!()
    }
    pub fn fetch_partition_async(
        &mut self,
        part_req: FetchPartitionRequest,
        ch: std::sync::mpsc::Sender<FetchPartitionResponse>,
    ) {
        todo!()
    }
    pub fn fetch_partition(&mut self, part_req: FetchPartitionRequest) -> FetchPartitionResponse {
        todo!()
    }
}

pub struct FetchUseCase {
    pub topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    pub record_storage: Box<dyn crate::service::port::RecordStoragePort>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
}

pub fn new_fetch_usecase(
    topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    record_storage: Box<dyn crate::service::port::RecordStoragePort>,
) -> Box<FetchUseCase> {
    todo!()
}

pub struct FetchPartitionRequest {
    pub topic: String,
    pub partition: isize,
    pub fetch_offset: i64,
    pub max_bytes: isize,
}

pub struct FetchPartitionResponse {
    pub topic: String,
    pub partition: isize,
    pub error_code: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub records: Vec<crate::domain::Record>,
}

pub struct FetchRequest {
    pub replica_id: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub partitions: Vec<FetchPartitionRequest>,
}

pub struct FetchResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub partitions: Vec<FetchPartitionResponse>,
}

pub const parallel_threshold: i64 = 2;

pub const parallel_fetch_timeout_ms: i64 = 30000;
