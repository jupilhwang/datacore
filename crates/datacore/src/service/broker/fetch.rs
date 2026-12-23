// Fetch use case (sequential/parallel partition fetch).

impl FetchUseCase {
    pub fn execute(&mut self, req: FetchRequest) -> FetchResponse {
        if req.partitions.len() as i64 > parallel_threshold {
            self.execute_parallel(req)
        } else {
            self.execute_sequential(req)
        }
    }
    pub fn execute_sequential(&mut self, req: FetchRequest) -> FetchResponse {
        let partitions: Vec<FetchPartitionResponse> = req
            .partitions
            .into_iter()
            .map(|p| self.fetch_partition(p))
            .collect();
        FetchResponse {
            throttle_time_ms: 0,
            error_code: 0,
            partitions,
        }
    }
    pub fn execute_parallel(&mut self, req: FetchRequest) -> FetchResponse {
        let (tx, rx) = std::sync::mpsc::channel();
        let count = req.partitions.len();
        for p in req.partitions {
            self.fetch_partition_async(p, tx.clone());
        }
        drop(tx);
        let mut partitions = Vec::with_capacity(count);
        for resp in rx {
            partitions.push(resp);
        }
        FetchResponse {
            throttle_time_ms: 0,
            error_code: 0,
            partitions,
        }
    }
    pub fn fetch_partition_async(
        &mut self,
        part_req: FetchPartitionRequest,
        ch: std::sync::mpsc::Sender<FetchPartitionResponse>,
    ) {
        let resp = self.fetch_partition(part_req);
        let _ = ch.send(resp);
    }
    pub fn fetch_partition(&mut self, part_req: FetchPartitionRequest) -> FetchPartitionResponse {
        let topic = match self.topic_storage.get_topic(part_req.topic.clone()) {
            Ok(t) => t,
            Err(e) => {
                return FetchPartitionResponse {
                    topic: part_req.topic,
                    partition: part_req.partition,
                    error_code: crate::domain::ErrorCode::unknown_topic_or_partition as i16,
                    high_watermark: 0,
                    last_stable_offset: 0,
                    log_start_offset: 0,
                    records: Vec::new(),
                }
            }
        };
        if part_req.partition < 0 || part_req.partition >= topic.partition_count {
            return FetchPartitionResponse {
                topic: part_req.topic,
                partition: part_req.partition,
                error_code: crate::domain::ErrorCode::unknown_topic_or_partition as i16,
                high_watermark: 0,
                last_stable_offset: 0,
                log_start_offset: 0,
                records: Vec::new(),
            };
        }
        let max_bytes = if part_req.max_bytes > 0 {
            part_req.max_bytes
        } else {
            1024 * 1024
        };
        match self.record_storage.fetch(
            part_req.topic.clone(),
            part_req.partition,
            part_req.fetch_offset,
            max_bytes,
        ) {
            Ok(res) => FetchPartitionResponse {
                topic: part_req.topic,
                partition: part_req.partition,
                error_code: 0,
                high_watermark: res.high_watermark,
                last_stable_offset: res.last_stable_offset,
                log_start_offset: res.log_start_offset,
                records: res.records,
            },
            Err(e) => FetchPartitionResponse {
                topic: part_req.topic,
                partition: part_req.partition,
                error_code: crate::domain::ErrorCode::unknown_server_error as i16,
                high_watermark: 0,
                last_stable_offset: 0,
                log_start_offset: 0,
                records: Vec::new(),
            },
        }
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
    Box::new(FetchUseCase {
        topic_storage,
        record_storage,
        logger: crate::service::port::logger_port::new_noop_logger(),
    })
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
