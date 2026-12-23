// Consumer group offset management business logic.

impl OffsetManager {
    pub fn commit_offsets(
        &mut self,
        req: crate::service::port::OffsetCommitRequest,
    ) -> Result<crate::service::port::OffsetCommitResponse, String> {
        if req.group_id.is_empty() {
            self.logger
                .warn("Invalid group_id: empty string".to_string(), Vec::new());
            return Err("invalid group_id".to_string());
        }
        if req.offsets.is_empty() {
            return Ok(crate::service::port::OffsetCommitResponse {
                results: Vec::new(),
            });
        }
        let offsets = req.offsets.clone();
        match self
            .offset_storage
            .commit_offsets(req.group_id.clone(), req.offsets)
        {
            Ok(()) => Ok(crate::service::port::OffsetCommitResponse {
                results: offsets
                    .iter()
                    .map(|o| crate::service::port::OffsetCommitResult {
                        topic: o.topic.clone(),
                        partition: o.partition,
                        error_code: 0,
                        error_message: String::new(),
                    })
                    .collect(),
            }),
            Err(e) => Ok(crate::service::port::OffsetCommitResponse {
                results: offsets
                    .iter()
                    .map(|o| crate::service::port::OffsetCommitResult {
                        topic: o.topic.clone(),
                        partition: o.partition,
                        error_code: crate::domain::ErrorCode::unknown_server_error as i16,
                        error_message: e.clone(),
                    })
                    .collect(),
            }),
        }
    }
    pub fn fetch_offsets(
        &mut self,
        req: crate::service::port::OffsetFetchRequest,
    ) -> Result<crate::service::port::OffsetFetchResponse, String> {
        if req.group_id.is_empty() {
            return Ok(crate::service::port::OffsetFetchResponse {
                results: Vec::new(),
                error_code: crate::domain::ErrorCode::invalid_group_id as i16,
            });
        }
        if req.partitions.is_empty() {
            return Ok(crate::service::port::OffsetFetchResponse {
                results: Vec::new(),
                error_code: 0,
            });
        }
        let fetched = match self
            .offset_storage
            .fetch_offsets(req.group_id.clone(), req.partitions)
        {
            Ok(v) => v,
            Err(_) => {
                return Ok(crate::service::port::OffsetFetchResponse {
                    results: Vec::new(),
                    error_code: crate::domain::ErrorCode::unknown_server_error as i16,
                })
            }
        };
        let mut results = Vec::with_capacity(fetched.len());
        for f in fetched {
            match self.topic_storage.get_topic(f.topic.clone()) {
                Ok(meta) => {
                    let topic_id = if meta.topic_id.is_empty() {
                        None
                    } else {
                        Some(meta.topic_id)
                    };
                    results.push(create_fetch_result_with_topic_id(f, topic_id));
                }
                Err(_) => results.push(create_fetch_result_with_error(
                    f,
                    crate::domain::ErrorCode::unknown_topic_or_partition as i16,
                )),
            }
        }
        Ok(crate::service::port::OffsetFetchResponse {
            results,
            error_code: 0,
        })
    }
    pub fn fetch_offsets_by_topic_id(
        &mut self,
        group_id: String,
        topic_id: Vec<u8>,
        partitions: Vec<isize>,
    ) -> Result<crate::service::port::OffsetFetchResponse, String> {
        let meta = match self.topic_storage.get_topic_by_id(topic_id) {
            Ok(m) => m,
            Err(_) => {
                return Ok(crate::service::port::OffsetFetchResponse {
                    results: Vec::new(),
                    error_code: crate::domain::ErrorCode::unknown_topic_id as i16,
                })
            }
        };
        let topic_partitions = partitions
            .into_iter()
            .map(|p| crate::domain::TopicPartition {
                topic: meta.name.clone(),
                partition: p,
            })
            .collect();
        self.fetch_offsets(crate::service::port::OffsetFetchRequest {
            group_id,
            partitions: topic_partitions,
            require_stable: false,
        })
    }
}

pub struct OffsetManager {
    pub topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    pub offset_storage: Box<dyn crate::service::port::OffsetStoragePort>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
}

pub fn new_offset_manager(
    topic_storage: Box<dyn crate::service::port::TopicStoragePort>,
    offset_storage: Box<dyn crate::service::port::OffsetStoragePort>,
    logger: Box<dyn crate::service::port::LoggerPort>,
) -> Box<OffsetManager> {
    Box::new(OffsetManager {
        topic_storage,
        offset_storage,
        logger,
    })
}

pub fn create_fetch_result_with_topic_id(
    f: crate::domain::OffsetFetchResult,
    topic_id: Option<Vec<u8>>,
) -> crate::service::port::OffsetFetchResult {
    crate::service::port::OffsetFetchResult {
        topic: f.topic,
        topic_id,
        partition: f.partition,
        committed_offset: f.offset,
        committed_leader_epoch: -1,
        metadata: f.metadata,
        error_code: f.error_code,
    }
}

pub fn create_fetch_result_with_error(
    f: crate::domain::OffsetFetchResult,
    error_code: i16,
) -> crate::service::port::OffsetFetchResult {
    crate::service::port::OffsetFetchResult {
        topic: f.topic,
        topic_id: None,
        partition: f.partition,
        committed_offset: f.offset,
        committed_leader_epoch: -1,
        metadata: f.metadata,
        error_code,
    }
}
