// AlterConfigs / CreatePartitions / DeleteRecords handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl AlterConfigsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::alter_configs, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            w.write_i16(r.error_code);
            w.write_nullable_string(r.error_message.clone());
            w.write_i8(r.resource_type);
            if flexible {
                w.write_compact_string(r.resource_name.clone());
            } else {
                w.write_string(r.resource_name.clone());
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

impl CreatePartitionsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::create_partitions, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            if flexible {
                w.write_compact_string(r.name.clone());
            } else {
                w.write_string(r.name.clone());
            }
            w.write_i16(r.error_code);
            w.write_nullable_string(r.error_message.clone());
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

impl DeleteRecordsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::delete_records, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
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
            if flexible {
                w.write_compact_array_len(t.partitions.len() as isize);
            } else {
                w.write_array_len(t.partitions.len() as isize);
            }
            for p in &t.partitions {
                w.write_i32(p.partition_index);
                w.write_i64(p.low_watermark);
                w.write_i16(p.error_code);
                if flexible {
                    w.write_tagged_fields();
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

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_alter_configs(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::alter_configs, version);
        let req = parse_alter_configs_request(new_reader(body), version, flexible)?;
        let results = req
            .resources
            .into_iter()
            .map(|r| {
                let error_code = if r.resource_type == 2
                    && self.storage.get_topic(r.resource_name.clone()).is_err()
                {
                    3
                } else {
                    0
                };
                AlterConfigsResult {
                    error_code,
                    error_message: if error_code == 0 {
                        None
                    } else {
                        Some("resource not found".to_string())
                    },
                    resource_type: r.resource_type,
                    resource_name: r.resource_name,
                }
            })
            .collect();
        Ok(AlterConfigsResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_create_partitions(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::create_partitions, version);
        let req = parse_create_partitions_request(new_reader(body), version, flexible)?;
        let mut results = Vec::new();
        for t in req.topics {
            let (error_code, error_message) = if req.validate_only {
                (0, None)
            } else {
                match self
                    .storage
                    .add_partitions(t.name.clone(), t.count as isize)
                {
                    Ok(()) => (0, None),
                    Err(e) => (37, Some(e)),
                }
            };
            results.push(CreatePartitionsResult {
                name: t.name,
                error_code,
                error_message,
            });
        }
        Ok(CreatePartitionsResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_delete_records(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::delete_records, version);
        let req = parse_delete_records_request(new_reader(body), version, flexible)?;
        let mut topics = Vec::new();
        for t in req.topics {
            let mut partitions = Vec::new();
            for p in t.partitions {
                let (error_code, low_watermark) = match self.storage.delete_records(
                    t.name.clone(),
                    p.partition_index as isize,
                    p.offset,
                ) {
                    Ok(()) => (0, p.offset),
                    Err(_) => (3, -1),
                };
                partitions.push(DeleteRecordsResponsePartition {
                    partition_index: p.partition_index,
                    low_watermark,
                    error_code,
                });
            }
            topics.push(DeleteRecordsResponseTopic {
                name: t.name,
                partitions,
            });
        }
        Ok(DeleteRecordsResponse {
            throttle_time_ms: 0,
            topics,
        }
        .encode(version))
    }
}

pub struct AlterConfigsRequest {
    pub resources: Vec<AlterConfigsResource>,
    pub validate_only: bool,
}

pub struct AlterConfigsResource {
    pub resource_type: i8,
    pub resource_name: String,
    pub configs: Vec<AlterConfigsEntry>,
}

pub struct AlterConfigsEntry {
    pub name: String,
    pub value: Option<String>,
}

pub struct AlterConfigsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<AlterConfigsResult>,
}

pub struct AlterConfigsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
}

pub fn parse_alter_configs_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<AlterConfigsRequest, String> {
    let rcount = reader.read_flex_array_len(is_flexible)?;
    let mut resources = Vec::new();
    for _ in 0..rcount {
        let resource_type = reader.read_i8()?;
        let resource_name = reader.read_flex_string(is_flexible)?;
        let ccount = reader.read_flex_array_len(is_flexible)?;
        let mut configs = Vec::new();
        for _ in 0..ccount {
            let name = reader.read_flex_string(is_flexible)?;
            let value = reader.read_flex_nullable_string(is_flexible)?;
            configs.push(AlterConfigsEntry {
                name,
                value: if value.is_empty() { None } else { Some(value) },
            });
        }
        resources.push(AlterConfigsResource {
            resource_type,
            resource_name,
            configs,
        });
    }
    let validate_only = reader.read_i8()? != 0;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(AlterConfigsRequest {
        resources,
        validate_only,
    })
}

pub struct CreatePartitionsRequest {
    pub topics: Vec<CreatePartitionsTopic>,
    pub timeout_ms: i32,
    pub validate_only: bool,
}

pub struct CreatePartitionsTopic {
    pub name: String,
    pub count: i32,
    pub assignments: Option<Vec<CreatePartitionsAssignment>>,
}

pub struct CreatePartitionsAssignment {
    pub broker_ids: Vec<i32>,
}

pub struct CreatePartitionsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<CreatePartitionsResult>,
}

pub struct CreatePartitionsResult {
    pub name: String,
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn parse_create_partitions_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<CreatePartitionsRequest, String> {
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let name = reader.read_flex_string(is_flexible)?;
        let count = reader.read_i32()?;
        let assign_count = if is_flexible {
            reader.read_compact_array_len()?
        } else {
            reader.read_array_len()?
        };
        let assignments = if assign_count < 0 {
            None
        } else {
            let mut list = Vec::new();
            for _ in 0..assign_count {
                let bcount = if is_flexible {
                    reader.read_compact_array_len()?
                } else {
                    reader.read_array_len()?
                };
                let mut broker_ids = Vec::new();
                for _ in 0..bcount {
                    broker_ids.push(reader.read_i32()?);
                }
                list.push(CreatePartitionsAssignment { broker_ids });
            }
            Some(list)
        };
        topics.push(CreatePartitionsTopic {
            name,
            count,
            assignments,
        });
    }
    let timeout_ms = reader.read_i32()?;
    let validate_only = reader.read_i8()? != 0;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(CreatePartitionsRequest {
        topics,
        timeout_ms,
        validate_only,
    })
}

pub struct DeleteRecordsRequest {
    pub topics: Vec<DeleteRecordsTopic>,
    pub timeout_ms: i32,
}

pub struct DeleteRecordsTopic {
    pub name: String,
    pub partitions: Vec<DeleteRecordsPartition>,
}

pub struct DeleteRecordsPartition {
    pub partition_index: i32,
    pub offset: i64,
}

pub struct DeleteRecordsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<DeleteRecordsResponseTopic>,
}

pub struct DeleteRecordsResponseTopic {
    pub name: String,
    pub partitions: Vec<DeleteRecordsResponsePartition>,
}

pub struct DeleteRecordsResponsePartition {
    pub partition_index: i32,
    pub low_watermark: i64,
    pub error_code: i16,
}

pub fn parse_delete_records_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DeleteRecordsRequest, String> {
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let name = reader.read_flex_string(is_flexible)?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let offset = reader.read_i64()?;
            partitions.push(DeleteRecordsPartition {
                partition_index,
                offset,
            });
        }
        topics.push(DeleteRecordsTopic { name, partitions });
    }
    let timeout_ms = reader.read_i32()?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DeleteRecordsRequest { topics, timeout_ms })
}
