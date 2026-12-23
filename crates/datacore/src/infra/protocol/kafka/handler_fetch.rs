// Fetch request handling.

use crate::infra::protocol::kafka::codec::{encode_record_batch, new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl FetchResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::fetch, version);
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if version >= 7 {
            w.write_i16(self.error_code);
            w.write_i32(self.session_id);
        }
        if flexible {
            w.write_compact_array_len(self.topics.len() as isize);
        } else {
            w.write_array_len(self.topics.len() as isize);
        }
        for t in &self.topics {
            if version >= 13 {
                w.write_uuid(t.topic_id.clone());
            } else if flexible {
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
                w.write_i16(p.error_code);
                w.write_i64(p.high_watermark);
                if version >= 4 {
                    w.write_i64(p.last_stable_offset);
                }
                if version >= 5 {
                    w.write_i64(p.log_start_offset);
                }
                if version >= 4 {
                    if flexible {
                        w.write_compact_array_len(0);
                    } else {
                        w.write_array_len(0);
                    }
                }
                if version >= 11 {
                    w.write_i32(-1);
                }
                if flexible {
                    w.write_compact_bytes(p.records.clone());
                } else {
                    w.write_bytes(p.records.clone());
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if version >= 16 {
            if flexible {
                w.write_compact_array_len(self.node_endpoints.len() as isize);
            } else {
                w.write_array_len(self.node_endpoints.len() as isize);
            }
            for n in &self.node_endpoints {
                w.write_i32(n.node_id);
                if flexible {
                    w.write_compact_string(n.host.clone());
                } else {
                    w.write_string(n.host.clone());
                }
                w.write_i32(n.port);
                if flexible {
                    w.write_compact_string(n.rack.clone());
                } else {
                    w.write_string(n.rack.clone());
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn apply_fetch_schema_decoding(
        &mut self,
        _topic_name: String,
        records: Vec<crate::domain::Record>,
        first_offset: i64,
    ) -> Vec<u8> {
        encode_record_batch(records, first_offset)
    }
    pub fn fetch_partition_data(
        &mut self,
        topic_name: String,
        p: FetchRequestPartition,
        _preferred_compression: i16,
    ) -> FetchPartitionResult {
        match self.storage.fetch(
            topic_name,
            p.partition as isize,
            p.fetch_offset,
            if p.partition_max_bytes > 0 {
                p.partition_max_bytes as isize
            } else {
                1024 * 1024
            },
        ) {
            Ok(res) => {
                let records = encode_record_batch(res.records.clone(), res.first_offset);
                let record_count = res.records.len() as isize;
                let total_bytes = records.len() as i64;
                FetchPartitionResult {
                    response: FetchResponsePartition {
                        partition_index: p.partition,
                        error_code: 0,
                        high_watermark: res.high_watermark,
                        last_stable_offset: res.last_stable_offset,
                        log_start_offset: res.log_start_offset,
                        records,
                    },
                    record_count,
                    total_bytes,
                    bytes_saved: 0,
                }
            }
            Err(_) => FetchPartitionResult {
                response: FetchResponsePartition {
                    partition_index: p.partition,
                    error_code: 3,
                    high_watermark: 0,
                    last_stable_offset: 0,
                    log_start_offset: 0,
                    records: Vec::new(),
                },
                record_count: 0,
                total_bytes: 0,
                bytes_saved: 0,
            },
        }
    }
    pub fn process_fetch(
        &mut self,
        req: FetchRequest,
        _version: i16,
    ) -> Result<FetchResponse, String> {
        let mut topics = Vec::new();
        for t in req.topics {
            let compression = self.get_topic_compression_type(t.name.clone());
            let partitions = t
                .partitions
                .into_iter()
                .map(|p| {
                    self.fetch_partition_data(t.name.clone(), p, compression)
                        .response
                })
                .collect();
            topics.push(FetchResponseTopic {
                name: t.name,
                topic_id: t.topic_id,
                partitions,
            });
        }
        Ok(FetchResponse {
            throttle_time_ms: 0,
            error_code: 0,
            session_id: 0,
            topics,
            node_endpoints: Vec::new(),
        })
    }
    pub fn get_topic_compression_type(&mut self, topic_name: String) -> i16 {
        self.storage
            .get_topic(topic_name)
            .ok()
            .and_then(|t| t.config.get("compression.type").cloned())
            .and_then(|s| {
                crate::service::port::compression_port::compression_type_from_string(s).ok()
            })
            .unwrap_or(0)
    }
    pub fn compress_records_for_fetch(
        &mut self,
        records_data: Vec<u8>,
        compression_type: i16,
        _topic_name: String,
        _partition: i32,
    ) -> CompressionResult {
        if compression_type == 0 || records_data.is_empty() {
            return CompressionResult {
                data: records_data,
                bytes_saved: 0,
            };
        }
        match self
            .compression_service
            .compress(records_data.clone(), compression_type)
        {
            Ok(compressed) if compressed.len() < records_data.len() => {
                let saved = (records_data.len() - compressed.len()) as i64;
                CompressionResult {
                    data: compressed,
                    bytes_saved: saved,
                }
            }
            _ => CompressionResult {
                data: records_data,
                bytes_saved: 0,
            },
        }
    }
    pub fn handle_fetch(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::fetch, version);
        let req = parse_fetch_request(new_reader(body), version, flexible)?;
        Ok(self.process_fetch(req, version)?.encode(version))
    }
}

pub struct FetchRequest {
    pub replica_id: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub topics: Vec<FetchRequestTopic>,
    pub forgotten_topics_data: Vec<FetchRequestForgottenTopic>,
}

pub struct FetchRequestForgottenTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partitions: Vec<i32>,
}

pub struct FetchRequestTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partitions: Vec<FetchRequestPartition>,
}

pub struct FetchRequestPartition {
    pub partition: i32,
    pub fetch_offset: i64,
    pub partition_max_bytes: i32,
}

pub struct FetchResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub session_id: i32,
    pub topics: Vec<FetchResponseTopic>,
    pub node_endpoints: Vec<NodeEndpoint>,
}

pub struct FetchResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partitions: Vec<FetchResponsePartition>,
}

pub struct FetchResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub records: Vec<u8>,
}

pub struct NodeEndpoint {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
}

pub fn parse_fetch_partition(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<FetchRequestPartition, String> {
    let partition = reader.read_i32()?;
    let fetch_offset = if version >= 9 {
        let _current_leader_epoch = reader.read_i32()?;
        let off = reader.read_i64()?;
        let _last_fetched_epoch = reader.read_i32()?;
        let _log_start_offset = reader.read_i64()?;
        off
    } else {
        reader.read_i64()?
    };
    let partition_max_bytes = reader.read_i32()?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(FetchRequestPartition {
        partition,
        fetch_offset,
        partition_max_bytes,
    })
}

pub fn parse_fetch_topic(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<FetchRequestTopic, String> {
    let (name, topic_id) = if version >= 13 {
        let id = reader.read_uuid()?;
        let n = reader.read_flex_string(is_flexible)?;
        (n, id)
    } else {
        (reader.read_flex_string(is_flexible)?, Vec::new())
    };
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut partitions = Vec::new();
    for _ in 0..count {
        let partition = reader.read_i32()?;
        let fetch_offset = if version >= 9 {
            let _current_leader_epoch = reader.read_i32()?;
            let off = reader.read_i64()?;
            let _last_fetched_epoch = reader.read_i32()?;
            let _log_start_offset = reader.read_i64()?;
            off
        } else {
            reader.read_i64()?
        };
        let partition_max_bytes = reader.read_i32()?;
        reader.skip_flex_tagged_fields(is_flexible)?;
        partitions.push(FetchRequestPartition {
            partition,
            fetch_offset,
            partition_max_bytes,
        });
    }
    Ok(FetchRequestTopic {
        name,
        topic_id,
        partitions,
    })
}

pub fn parse_fetch_forgotten_topics(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<Vec<FetchRequestForgottenTopic>, String> {
    let mut out = Vec::new();
    if version < 7 {
        return Ok(out);
    }
    let count = reader.read_flex_array_len(is_flexible)?;
    for _ in 0..count {
        let (name, topic_id) = if version >= 13 {
            let id = reader.read_uuid()?;
            let n = reader.read_flex_string(is_flexible)?;
            (n, id)
        } else {
            (reader.read_flex_string(is_flexible)?, Vec::new())
        };
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        out.push(FetchRequestForgottenTopic {
            name,
            topic_id,
            partitions,
        });
    }
    Ok(out)
}

pub fn parse_fetch_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<FetchRequest, String> {
    let replica_id = reader.read_i32()?;
    let max_wait_ms = reader.read_i32()?;
    let min_bytes = reader.read_i32()?;
    let max_bytes = if version >= 3 { reader.read_i32()? } else { 0 };
    let isolation_level = if version >= 4 { reader.read_i8()? } else { 0 };
    if version >= 7 {
        let _session_id = reader.read_i32()?;
        let _session_epoch = reader.read_i32()?;
    }
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let (name, topic_id) = if version >= 13 {
            let id = reader.read_uuid()?;
            let n = reader.read_flex_string(is_flexible)?;
            (n, id)
        } else {
            (reader.read_flex_string(is_flexible)?, Vec::new())
        };
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition = reader.read_i32()?;
            let fetch_offset = if version >= 9 {
                let _current_leader_epoch = reader.read_i32()?;
                let off = reader.read_i64()?;
                let _last_fetched_epoch = reader.read_i32()?;
                let _log_start_offset = reader.read_i64()?;
                off
            } else {
                reader.read_i64()?
            };
            let partition_max_bytes = reader.read_i32()?;
            reader.skip_flex_tagged_fields(is_flexible)?;
            partitions.push(FetchRequestPartition {
                partition,
                fetch_offset,
                partition_max_bytes,
            });
        }
        topics.push(FetchRequestTopic {
            name,
            topic_id,
            partitions,
        });
    }
    let mut forgotten_topics_data = Vec::new();
    if version >= 7 {
        let fcount = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..fcount {
            let (fname, ftopic_id) = if version >= 13 {
                let id = reader.read_uuid()?;
                let n = reader.read_flex_string(is_flexible)?;
                (n, id)
            } else {
                (reader.read_flex_string(is_flexible)?, Vec::new())
            };
            let pcount = reader.read_flex_array_len(is_flexible)?;
            let mut partitions = Vec::new();
            for _ in 0..pcount {
                partitions.push(reader.read_i32()?);
            }
            forgotten_topics_data.push(FetchRequestForgottenTopic {
                name: fname,
                topic_id: ftopic_id,
                partitions,
            });
        }
    }
    if version >= 11 && reader.remaining() > 0 {
        let _rack_id = reader.read_flex_string(is_flexible)?;
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(FetchRequest {
        replica_id,
        max_wait_ms,
        min_bytes,
        max_bytes,
        isolation_level,
        topics,
        forgotten_topics_data,
    })
}

pub struct FetchPartitionResult {
    pub response: FetchResponsePartition,
    pub record_count: isize,
    pub total_bytes: i64,
    pub bytes_saved: i64,
}

pub struct CompressionResult {
    pub data: Vec<u8>,
    pub bytes_saved: i64,
}

pub fn simple_fetch_to_fetch_request(simple: SimpleFetchRequest) -> FetchRequest {
    FetchRequest {
        replica_id: simple.replica_id,
        max_wait_ms: simple.max_wait_ms,
        min_bytes: simple.min_bytes,
        max_bytes: simple.max_bytes,
        isolation_level: simple.isolation_level,
        topics: simple
            .topics
            .into_iter()
            .map(|t| FetchRequestTopic {
                name: t.name,
                topic_id: t.topic_id,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| FetchRequestPartition {
                        partition: p.partition,
                        fetch_offset: p.fetch_offset,
                        partition_max_bytes: p.partition_max_bytes,
                    })
                    .collect(),
            })
            .collect(),
        forgotten_topics_data: simple
            .forgotten_topics
            .into_iter()
            .map(|f| FetchRequestForgottenTopic {
                name: f.name,
                topic_id: f.topic_id,
                partitions: f.partitions,
            })
            .collect(),
    }
}

pub struct SimpleFetchRequest {
    pub replica_id: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub session_id: i32,
    pub session_epoch: i32,
    pub topics: Vec<SimpleFetchTopic>,
    pub forgotten_topics: Vec<ForgottenTopic>,
    pub rack_id: String,
}

pub struct SimpleFetchTopic {
    pub topic_id: Vec<u8>,
    pub name: String,
    pub partitions: Vec<SimpleFetchPartition>,
}

pub struct SimpleFetchPartition {
    pub partition: i32,
    pub current_leader_epoch: i32,
    pub fetch_offset: i64,
    pub last_fetched_epoch: i32,
    pub log_start_offset: i64,
    pub partition_max_bytes: i32,
}

pub struct ForgottenTopic {
    pub topic_id: Vec<u8>,
    pub name: String,
    pub partitions: Vec<i32>,
}

pub fn parse_simple_fetch_partition(
    mut reader: BinaryReader,
    version: i16,
    flexible: bool,
) -> Result<SimpleFetchPartition, String> {
    let partition = reader.read_i32()?;
    let current_leader_epoch = if version >= 9 { reader.read_i32()? } else { -1 };
    let fetch_offset = reader.read_i64()?;
    let last_fetched_epoch = if version >= 12 {
        reader.read_i32()?
    } else {
        -1
    };
    let log_start_offset = if version >= 5 { reader.read_i64()? } else { 0 };
    let partition_max_bytes = reader.read_i32()?;
    reader.skip_flex_tagged_fields(flexible)?;
    Ok(SimpleFetchPartition {
        partition,
        current_leader_epoch,
        fetch_offset,
        last_fetched_epoch,
        log_start_offset,
        partition_max_bytes,
    })
}

pub fn parse_simple_fetch_topic(
    mut reader: BinaryReader,
    version: i16,
    flexible: bool,
) -> Result<SimpleFetchTopic, String> {
    let topic_id = if version >= 13 {
        reader.read_uuid()?
    } else {
        Vec::new()
    };
    let name = reader.read_flex_string(flexible)?;
    let pcount = reader.read_flex_array_len(flexible)?;
    let mut partitions = Vec::new();
    for _ in 0..pcount {
        let partition = reader.read_i32()?;
        let current_leader_epoch = if version >= 9 { reader.read_i32()? } else { -1 };
        let fetch_offset = reader.read_i64()?;
        let last_fetched_epoch = if version >= 12 {
            reader.read_i32()?
        } else {
            -1
        };
        let log_start_offset = if version >= 5 { reader.read_i64()? } else { 0 };
        let partition_max_bytes = reader.read_i32()?;
        reader.skip_flex_tagged_fields(flexible)?;
        partitions.push(SimpleFetchPartition {
            partition,
            current_leader_epoch,
            fetch_offset,
            last_fetched_epoch,
            log_start_offset,
            partition_max_bytes,
        });
    }
    Ok(SimpleFetchTopic {
        topic_id,
        name,
        partitions,
    })
}

pub fn parse_simple_forgotten_topics(
    mut reader: BinaryReader,
    version: i16,
    flexible: bool,
) -> Result<Vec<ForgottenTopic>, String> {
    let mut out = Vec::new();
    if version < 7 {
        return Ok(out);
    }
    let count = reader.read_flex_array_len(flexible)?;
    for _ in 0..count {
        let topic_id = if version >= 13 {
            reader.read_uuid()?
        } else {
            Vec::new()
        };
        let name = reader.read_flex_string(flexible)?;
        let pcount = reader.read_flex_array_len(flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        out.push(ForgottenTopic {
            topic_id,
            name,
            partitions,
        });
    }
    Ok(out)
}

pub fn parse_fetch_request_simple(
    data: Vec<u8>,
    version: i16,
    flexible: bool,
) -> Result<SimpleFetchRequest, String> {
    let mut reader = new_reader(data);
    let replica_id = reader.read_i32()?;
    let max_wait_ms = reader.read_i32()?;
    let min_bytes = reader.read_i32()?;
    let max_bytes = if version >= 3 { reader.read_i32()? } else { 0 };
    let isolation_level = if version >= 4 { reader.read_i8()? } else { 0 };
    let (session_id, session_epoch) = if version >= 7 {
        (reader.read_i32()?, reader.read_i32()?)
    } else {
        (0, -1)
    };
    let tcount = reader.read_flex_array_len(flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = if version >= 13 {
            reader.read_uuid()?
        } else {
            Vec::new()
        };
        let name = reader.read_flex_string(flexible)?;
        let pcount = reader.read_flex_array_len(flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition = reader.read_i32()?;
            let current_leader_epoch = if version >= 9 { reader.read_i32()? } else { -1 };
            let fetch_offset = reader.read_i64()?;
            let last_fetched_epoch = if version >= 12 {
                reader.read_i32()?
            } else {
                -1
            };
            let log_start_offset = if version >= 5 { reader.read_i64()? } else { 0 };
            let partition_max_bytes = reader.read_i32()?;
            reader.skip_flex_tagged_fields(flexible)?;
            partitions.push(SimpleFetchPartition {
                partition,
                current_leader_epoch,
                fetch_offset,
                last_fetched_epoch,
                log_start_offset,
                partition_max_bytes,
            });
        }
        topics.push(SimpleFetchTopic {
            topic_id,
            name,
            partitions,
        });
    }
    let mut forgotten_topics = Vec::new();
    if version >= 7 {
        let fcount = reader.read_flex_array_len(flexible)?;
        for _ in 0..fcount {
            let topic_id = if version >= 13 {
                reader.read_uuid()?
            } else {
                Vec::new()
            };
            let name = reader.read_flex_string(flexible)?;
            let pcount = reader.read_flex_array_len(flexible)?;
            let mut partitions = Vec::new();
            for _ in 0..pcount {
                partitions.push(reader.read_i32()?);
            }
            forgotten_topics.push(ForgottenTopic {
                topic_id,
                name,
                partitions,
            });
        }
    }
    let rack_id = if version >= 11 && reader.remaining() > 0 {
        reader.read_flex_string(flexible)?
    } else {
        String::new()
    };
    reader.skip_flex_tagged_fields(flexible)?;
    Ok(SimpleFetchRequest {
        replica_id,
        max_wait_ms,
        min_bytes,
        max_bytes,
        isolation_level,
        session_id,
        session_epoch,
        topics,
        forgotten_topics,
        rack_id,
    })
}
