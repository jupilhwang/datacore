// CreateTopics / DeleteTopics request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl CreateTopicsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::create_topics, version);
        let mut w = new_writer();
        if version >= 2 {
            w.write_i32(self.throttle_time_ms);
        }
        if flexible {
            w.write_compact_array_len(self.topics.len() as isize);
        } else {
            w.write_array_len(self.topics.len() as isize);
        }
        for t in &self.topics {
            if flexible {
                w.write_compact_string(t.name.clone());
            } else {
                w.write_string(t.name.clone());
            }
            if version >= 7 {
                w.write_uuid(t.topic_id.clone());
            }
            w.write_i16(t.error_code);
            if version >= 1 {
                w.write_nullable_string(t.error_message.clone());
            }
            if version >= 5 {
                w.write_i32(t.num_partitions);
                w.write_i16(t.replication_factor);
                if flexible {
                    w.write_compact_array_len(0);
                } else {
                    w.write_array_len(0);
                }
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl DeleteTopicsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::delete_topics, version);
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if flexible {
            w.write_compact_array_len(self.topics.len() as isize);
        } else {
            w.write_array_len(self.topics.len() as isize);
        }
        for t in &self.topics {
            if version >= 6 {
                w.write_nullable_string(Some(t.name.clone()));
                w.write_uuid(t.topic_id.clone());
            } else {
                if flexible {
                    w.write_compact_string(t.name.clone());
                } else {
                    w.write_string(t.name.clone());
                }
            }
            w.write_i16(t.error_code);
            if version >= 5 {
                w.write_nullable_string(t.error_message.clone());
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_create_topics(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::create_topics, version);
        let req = parse_create_topics_request(new_reader(body), version, flexible)?;
        Ok(self.process_create_topics(req, version)?.encode(version))
    }
    pub fn handle_delete_topics(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::delete_topics, version);
        let req = parse_delete_topics_request(new_reader(body), version, flexible)?;
        Ok(self.process_delete_topics(req, version)?.encode(version))
    }
    pub fn process_create_topics(
        &mut self,
        req: CreateTopicsRequest,
        _version: i16,
    ) -> Result<CreateTopicsResponse, String> {
        let mut topics = Vec::new();
        for t in req.topics {
            let cfg = crate::domain::TopicConfig {
                retention_ms: 604800000,
                retention_bytes: -1,
                segment_bytes: 1073741824,
                cleanup_policy: "delete".to_string(),
                min_insync_replicas: 1,
                max_message_bytes: 1048576,
                compression_type: t
                    .configs
                    .get("compression.type")
                    .cloned()
                    .unwrap_or_else(|| "none".to_string()),
            };
            if req.validate_only {
                topics.push(CreateTopicsResponseTopic {
                    name: t.name.clone(),
                    topic_id: Vec::new(),
                    error_code: 0,
                    error_message: None,
                    num_partitions: t.num_partitions,
                    replication_factor: t.replication_factor,
                });
                continue;
            }
            match self
                .storage
                .create_topic(t.name.clone(), t.num_partitions.max(1) as isize, cfg)
            {
                Ok(meta) => topics.push(CreateTopicsResponseTopic {
                    name: t.name,
                    topic_id: meta.topic_id,
                    error_code: 0,
                    error_message: None,
                    num_partitions: t.num_partitions,
                    replication_factor: t.replication_factor,
                }),
                Err(e) => topics.push(CreateTopicsResponseTopic {
                    name: t.name,
                    topic_id: Vec::new(),
                    error_code: if e.contains("exists") { 36 } else { 42 },
                    error_message: Some(e),
                    num_partitions: t.num_partitions,
                    replication_factor: t.replication_factor,
                }),
            }
        }
        Ok(CreateTopicsResponse {
            throttle_time_ms: 0,
            topics,
        })
    }
    pub fn process_delete_topics(
        &mut self,
        req: DeleteTopicsRequest,
        _version: i16,
    ) -> Result<DeleteTopicsResponse, String> {
        let mut topics = Vec::new();
        for t in req.topics {
            let name = t.name.clone();
            let (error_code, error_message) = match self.storage.delete_topic(name.clone()) {
                Ok(()) => (0, None),
                Err(e) => (3, Some(e)),
            };
            topics.push(DeleteTopicsResponseTopic {
                name,
                topic_id: t.topic_id,
                error_code,
                error_message,
            });
        }
        Ok(DeleteTopicsResponse {
            throttle_time_ms: 0,
            topics,
        })
    }
}

pub struct CreateTopicsRequest {
    pub topics: Vec<CreateTopicsRequestTopic>,
    pub timeout_ms: i32,
    pub validate_only: bool,
}

pub struct CreateTopicsRequestTopic {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub configs: std::collections::HashMap<String, String>,
}

pub fn parse_create_topics_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<CreateTopicsRequest, String> {
    let count = if is_flexible {
        reader.read_compact_array_len()?
    } else {
        reader.read_array_len()?
    };
    let mut topics = Vec::new();
    for _ in 0..count {
        let name = reader.read_flex_string(is_flexible)?;
        let num_partitions = reader.read_i32()?;
        let replication_factor = reader.read_i16()?;
        let assign_count = if is_flexible {
            reader.read_compact_array_len()?
        } else {
            reader.read_array_len()?
        };
        for _ in 0..assign_count {
            let pcount = if is_flexible {
                reader.read_compact_array_len()?
            } else {
                reader.read_array_len()?
            };
            for _ in 0..pcount {
                let _ = reader.read_i32()?;
            }
        }
        let config_count = if is_flexible {
            reader.read_compact_array_len()?
        } else {
            reader.read_array_len()?
        };
        let mut configs = std::collections::HashMap::new();
        for _ in 0..config_count {
            let k = reader.read_flex_string(is_flexible)?;
            let v = reader.read_flex_nullable_string(is_flexible)?;
            configs.insert(k, v);
        }
        topics.push(CreateTopicsRequestTopic {
            name,
            num_partitions,
            replication_factor,
            configs,
        });
    }
    let timeout_ms = reader.read_i32()?;
    let validate_only = if version >= 1 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(CreateTopicsRequest {
        topics,
        timeout_ms,
        validate_only,
    })
}

pub struct DeleteTopicsRequest {
    pub topics: Vec<DeleteTopicsRequestTopic>,
    pub timeout_ms: i32,
}

pub struct DeleteTopicsRequestTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
}

pub fn parse_delete_topics_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DeleteTopicsRequest, String> {
    let count = if is_flexible {
        reader.read_compact_array_len()?
    } else {
        reader.read_array_len()?
    };
    let mut topics = Vec::new();
    for _ in 0..count {
        if version >= 6 {
            let name = reader.read_flex_nullable_string(is_flexible)?;
            let topic_id = reader.read_uuid()?;
            topics.push(DeleteTopicsRequestTopic { name, topic_id });
        } else {
            let name = reader.read_flex_string(is_flexible)?;
            topics.push(DeleteTopicsRequestTopic {
                name,
                topic_id: Vec::new(),
            });
        }
    }
    let timeout_ms = reader.read_i32()?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DeleteTopicsRequest { topics, timeout_ms })
}

pub struct CreateTopicsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<CreateTopicsResponseTopic>,
}

pub struct CreateTopicsResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub num_partitions: i32,
    pub replication_factor: i16,
}

pub struct DeleteTopicsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<DeleteTopicsResponseTopic>,
}

pub struct DeleteTopicsResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub error_code: i16,
    pub error_message: Option<String>,
}
