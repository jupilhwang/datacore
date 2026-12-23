// Produce use case.

impl ProduceUseCase {
    pub fn execute(&mut self, req: ProduceRequest) -> Result<ProduceResponse, String> {
        let topic = self.topic_storage.get_topic(req.topic.clone())?;
        if req.partition < 0 || req.partition >= topic.partition_count {
            return Err(format!(
                "partition out of range: {} (topic has {} partitions)",
                req.partition, topic.partition_count
            ));
        }
        let res =
            self.record_storage
                .append(req.topic.clone(), req.partition, req.records, req.acks)?;
        Ok(ProduceResponse {
            topic: req.topic,
            partition: req.partition,
            error_code: 0,
            base_offset: res.base_offset,
            log_append_time: res.log_append_time,
        })
    }
}

pub struct ProduceUseCase {
    pub topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    pub record_storage: Box<dyn crate::service::port::RecordStoragePort>,
}

pub fn new_produce_usecase(
    topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    record_storage: Box<dyn crate::service::port::RecordStoragePort>,
) -> Box<ProduceUseCase> {
    Box::new(ProduceUseCase {
        topic_storage,
        record_storage,
    })
}

pub struct ProduceRequest {
    pub topic: String,
    pub partition: isize,
    pub records: Vec<crate::domain::Record>,
    pub acks: i16,
    pub timeout_ms: i32,
}

pub struct ProduceResponse {
    pub topic: String,
    pub partition: isize,
    pub error_code: i16,
    pub base_offset: i64,
    pub log_append_time: i64,
}
