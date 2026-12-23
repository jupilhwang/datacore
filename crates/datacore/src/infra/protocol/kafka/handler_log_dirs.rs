// DescribeLogDirs / AlterReplicaLogDirs handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl DescribeLogDirsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::describe_log_dirs, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if version >= 1 {
            w.write_i16(self.error_code);
        }
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            w.write_i16(r.error_code);
            if flexible {
                w.write_compact_string(r.log_dir.clone());
            } else {
                w.write_string(r.log_dir.clone());
            }
            if flexible {
                w.write_compact_array_len(r.topics.len() as isize);
            } else {
                w.write_array_len(r.topics.len() as isize);
            }
            for t in &r.topics {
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
                    w.write_i64(p.partition_size);
                    w.write_i64(p.offset_lag);
                    w.write_i8(if p.is_future_key { 1 } else { 0 });
                    if flexible {
                        w.write_tagged_fields();
                    }
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if version >= 3 {
                w.write_i64(r.total_bytes);
                w.write_i64(r.usable_bytes);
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

impl AlterReplicaLogDirsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::alter_replica_log_dirs, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for t in &self.results {
            if flexible {
                w.write_compact_string(t.topic_name.clone());
            } else {
                w.write_string(t.topic_name.clone());
            }
            if flexible {
                w.write_compact_array_len(t.partitions.len() as isize);
            } else {
                w.write_array_len(t.partitions.len() as isize);
            }
            for p in &t.partitions {
                w.write_i32(p.partition_index);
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
    pub fn handle_describe_log_dirs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::describe_log_dirs, version);
        let req = parse_describe_log_dirs_request(new_reader(body), version, flexible)?;
        Ok(self
            .process_describe_log_dirs(req, version)?
            .encode(version))
    }
    pub fn process_describe_log_dirs(
        &mut self,
        req: DescribeLogDirsRequest,
        _version: i16,
    ) -> Result<DescribeLogDirsResponse, String> {
        let mut topics = Vec::new();
        match req.topics {
            Some(list) => {
                for t in list {
                    topics.push(DescribeLogDirsTopicResult {
                        name: t.topic,
                        partitions: t
                            .partitions
                            .into_iter()
                            .map(|p| DescribeLogDirsPartitionResult {
                                partition_index: p,
                                partition_size: 0,
                                offset_lag: 0,
                                is_future_key: false,
                            })
                            .collect(),
                    });
                }
            }
            None => {
                if let Ok(list) = self.storage.list_topics() {
                    for t in list {
                        topics.push(DescribeLogDirsTopicResult {
                            name: t.name,
                            partitions: (0..t.partition_count.max(0) as i32)
                                .map(|p| DescribeLogDirsPartitionResult {
                                    partition_index: p,
                                    partition_size: 0,
                                    offset_lag: 0,
                                    is_future_key: false,
                                })
                                .collect(),
                        });
                    }
                }
            }
        }
        Ok(DescribeLogDirsResponse {
            throttle_time_ms: 0,
            error_code: 0,
            results: vec![DescribeLogDirsResult {
                error_code: 0,
                log_dir: virtual_log_dir.to_string(),
                topics,
                total_bytes: 0,
                usable_bytes: 0,
            }],
        })
    }
    pub fn handle_alter_replica_log_dirs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::alter_replica_log_dirs, version);
        let req = parse_alter_replica_log_dirs_request(new_reader(body), version, flexible)?;
        let mut results = Vec::new();
        for dir in req.dirs {
            for t in dir.topics {
                results.push(AlterReplicaLogDirTopicResult {
                    topic_name: t.name,
                    partitions: t
                        .partitions
                        .into_iter()
                        .map(|p| AlterReplicaLogDirPartitionResult {
                            partition_index: p,
                            error_code: 0,
                        })
                        .collect(),
                });
            }
        }
        Ok(AlterReplicaLogDirsResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
}

pub struct DescribeLogDirsRequest {
    pub topics: Option<Vec<DescribeLogDirsTopic>>,
}

pub struct DescribeLogDirsTopic {
    pub topic: String,
    pub partitions: Vec<i32>,
}

pub struct DescribeLogDirsResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub results: Vec<DescribeLogDirsResult>,
}

pub struct DescribeLogDirsResult {
    pub error_code: i16,
    pub log_dir: String,
    pub topics: Vec<DescribeLogDirsTopicResult>,
    pub total_bytes: i64,
    pub usable_bytes: i64,
}

pub struct DescribeLogDirsTopicResult {
    pub name: String,
    pub partitions: Vec<DescribeLogDirsPartitionResult>,
}

pub struct DescribeLogDirsPartitionResult {
    pub partition_index: i32,
    pub partition_size: i64,
    pub offset_lag: i64,
    pub is_future_key: bool,
}

pub fn parse_describe_log_dirs_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DescribeLogDirsRequest, String> {
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let topics = if tcount < 0 {
        None
    } else {
        let mut list = Vec::new();
        for _ in 0..tcount {
            let topic = reader.read_flex_string(is_flexible)?;
            let pcount = reader.read_flex_array_len(is_flexible)?;
            let mut partitions = Vec::new();
            for _ in 0..pcount {
                partitions.push(reader.read_i32()?);
            }
            list.push(DescribeLogDirsTopic { topic, partitions });
        }
        Some(list)
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DescribeLogDirsRequest { topics })
}

pub const virtual_log_dir: &'static str = "/var/kafka-logs";

pub struct AlterReplicaLogDirsRequest {
    pub dirs: Vec<AlterReplicaLogDir>,
}

pub struct AlterReplicaLogDir {
    pub path: String,
    pub topics: Vec<AlterReplicaLogDirTopic>,
}

pub struct AlterReplicaLogDirTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

pub struct AlterReplicaLogDirsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<AlterReplicaLogDirTopicResult>,
}

pub struct AlterReplicaLogDirTopicResult {
    pub topic_name: String,
    pub partitions: Vec<AlterReplicaLogDirPartitionResult>,
}

pub struct AlterReplicaLogDirPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
}

pub fn parse_alter_replica_log_dirs_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<AlterReplicaLogDirsRequest, String> {
    let dcount = reader.read_flex_array_len(is_flexible)?;
    let mut dirs = Vec::new();
    for _ in 0..dcount {
        let path = reader.read_flex_string(is_flexible)?;
        let tcount = reader.read_flex_array_len(is_flexible)?;
        let mut topics = Vec::new();
        for _ in 0..tcount {
            let name = reader.read_flex_string(is_flexible)?;
            let pcount = reader.read_flex_array_len(is_flexible)?;
            let mut partitions = Vec::new();
            for _ in 0..pcount {
                partitions.push(reader.read_i32()?);
            }
            topics.push(AlterReplicaLogDirTopic { name, partitions });
        }
        dirs.push(AlterReplicaLogDir { path, topics });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(AlterReplicaLogDirsRequest { dirs })
}
