// Topic lifecycle business logic.

impl TopicManager {
    pub fn create_topic(&mut self, req: CreateTopicRequest) -> CreateTopicResponse {
        let invalid = |name: String, code: i16, msg: &str| CreateTopicResponse {
            name,
            error_code: code,
            error_message: msg.to_string(),
            num_partitions: 0,
            replication_factor: 0,
        };
        if req.name.is_empty() || (req.name.starts_with("__") && req.name != "__schemas") {
            return invalid(
                req.name,
                crate::domain::ErrorCode::invalid_topic_exception as i16,
                "Invalid topic name",
            );
        }
        if req.num_partitions <= 0 {
            return invalid(
                req.name,
                crate::domain::ErrorCode::invalid_partitions as i16,
                "Number of partitions must be positive",
            );
        }
        if self.storage.get_topic(req.name.clone()).is_ok() {
            return invalid(
                req.name,
                crate::domain::ErrorCode::topic_already_exists as i16,
                "Topic already exists",
            );
        }
        let configs = req.configs.clone();
        let config = crate::domain::TopicConfig {
            retention_ms: crate::common::config_utils::parse_config_i64(
                configs.clone(),
                "retention.ms".to_string(),
                604800000,
            ),
            retention_bytes: crate::common::config_utils::parse_config_i64(
                configs.clone(),
                "retention.bytes".to_string(),
                -1,
            ),
            segment_bytes: crate::common::config_utils::parse_config_i64(
                configs.clone(),
                "segment.bytes".to_string(),
                1073741824,
            ),
            cleanup_policy: configs
                .get("cleanup.policy")
                .cloned()
                .unwrap_or_else(|| "delete".to_string()),
            min_insync_replicas: crate::common::config_utils::parse_config_int(
                configs.clone(),
                "min.insync.replicas".to_string(),
                1,
            ),
            max_message_bytes: crate::common::config_utils::parse_config_int(
                configs.clone(),
                "max.message.bytes".to_string(),
                1048576,
            ),
            compression_type: configs
                .get("compression.type")
                .cloned()
                .unwrap_or_else(|| "none".to_string()),
        };
        match self
            .storage
            .create_topic(req.name.clone(), req.num_partitions, config)
        {
            Ok(_) => CreateTopicResponse {
                name: req.name,
                error_code: 0,
                error_message: String::new(),
                num_partitions: req.num_partitions,
                replication_factor: req.replication_factor,
            },
            Err(e) => invalid(
                req.name,
                crate::domain::ErrorCode::unknown_server_error as i16,
                &e,
            ),
        }
    }
    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        if name.starts_with("__") && name != "__schemas" {
            return Err("Cannot delete internal topic".to_string());
        }
        self.storage.delete_topic(name)
    }
    pub fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        self.storage.list_topics()
    }
    pub fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        self.storage.get_topic(name)
    }
    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        let topic = self.storage.get_topic(name.clone())?;
        if new_count <= topic.partition_count {
            return Err("New partition count must be greater than current".to_string());
        }
        self.storage.add_partitions(name, new_count)
    }
}

pub struct TopicManager {
    pub storage: Box<dyn crate::service::port::TopicStoragePort>,
}

pub fn new_topic_manager(
    storage: Box<dyn crate::service::port::TopicStoragePort>,
) -> Box<TopicManager> {
    Box::new(TopicManager { storage })
}

pub struct CreateTopicRequest {
    pub name: String,
    pub num_partitions: isize,
    pub replication_factor: i16,
    pub configs: std::collections::HashMap<String, String>,
}

pub struct CreateTopicResponse {
    pub name: String,
    pub error_code: i16,
    pub error_message: String,
    pub num_partitions: isize,
    pub replication_factor: i16,
}
