// Produce request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer, parse_record_batch};
use crate::infra::protocol::kafka::{
    new_error_partition, request::is_flexible_version, ApiKey, BinaryReader, ErrorCode,
};

impl ProduceResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::produce, version);
        let mut w = new_writer();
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
                w.write_i32(p.index);
                w.write_i16(p.error_code);
                w.write_i64(p.base_offset);
                if version >= 2 {
                    w.write_i64(p.log_append_time);
                }
                if version >= 5 {
                    w.write_i64(p.log_start_offset);
                }
                if version >= 8 {
                    if flexible {
                        w.write_compact_array_len(0);
                    } else {
                        w.write_array_len(0);
                    }
                    w.write_nullable_string(None);
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn process_produce(
        &mut self,
        req: ProduceRequest,
        _version: i16,
    ) -> Result<ProduceResponse, String> {
        let mut topics = Vec::new();
        for topic in req.topic_data {
            let topic_name = topic.name.clone();
            let mut partitions = Vec::new();
            for p in topic.partition_data {
                let records = match parse_record_batch(p.records.clone()) {
                    Ok(batch) => batch.records,
                    Err(_) => Vec::new(),
                };
                match self.store_with_auto_create(topic_name.clone(), p.index, records, req.acks) {
                    Ok(res) => partitions.push(ProduceResponsePartition {
                        index: p.index,
                        error_code: 0,
                        base_offset: res.base_offset,
                        log_append_time: res.log_append_time,
                        log_start_offset: res.log_start_offset,
                    }),
                    Err(_) => partitions.push(new_error_partition(
                        p.index,
                        ErrorCode::unknown_topic_or_partition,
                    )),
                }
            }
            topics.push(ProduceResponseTopic {
                name: topic_name,
                topic_id: topic.topic_id,
                partitions,
            });
        }
        Ok(ProduceResponse {
            topics,
            throttle_time_ms: 0,
        })
    }
    pub fn validate_produce_transaction(
        &mut self,
        _req: ProduceRequest,
    ) -> Option<ProduceResponse> {
        None
    }
    pub fn process_produce_partition(
        &mut self,
        topic_name: String,
        p: ProduceRequestPartition,
        acks: i16,
        _partitions: Vec<ProduceResponsePartition>,
    ) -> isize {
        let records = parse_record_batch(p.records)
            .map(|b| b.records)
            .unwrap_or_default();
        self.store_with_auto_create(topic_name, p.index, records, acks)
            .map(|r| r.base_offset as isize)
            .unwrap_or(-1)
    }
    pub fn apply_produce_schema_encoding(
        &mut self,
        _topic_name: String,
        _partition_index: i32,
        records: Vec<crate::domain::Record>,
        _partitions: Vec<ProduceResponsePartition>,
    ) -> Vec<crate::domain::Record> {
        records
    }
    pub fn handle_produce(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::produce, version);
        let req = parse_produce_request(new_reader(body), version, flexible)?;
        Ok(self.process_produce(req, version)?.encode(version))
    }
    pub fn build_produce_error_response_typed(
        &self,
        req: ProduceRequest,
        error_code: ErrorCode,
    ) -> ProduceResponse {
        ProduceResponse {
            topics: req
                .topic_data
                .into_iter()
                .map(|t| ProduceResponseTopic {
                    name: t.name,
                    topic_id: t.topic_id,
                    partitions: t
                        .partition_data
                        .into_iter()
                        .map(|p| new_error_partition(p.index, error_code))
                        .collect(),
                })
                .collect(),
            throttle_time_ms: 0,
        }
    }
}

pub struct ProduceRequest {
    pub transactional_id: Option<String>,
    pub acks: i16,
    pub timeout_ms: i32,
    pub topic_data: Vec<ProduceRequestTopic>,
}

pub struct ProduceRequestTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partition_data: Vec<ProduceRequestPartition>,
}

pub struct ProduceRequestPartition {
    pub index: i32,
    pub records: Vec<u8>,
}

pub struct ProduceResponse {
    pub topics: Vec<ProduceResponseTopic>,
    pub throttle_time_ms: i32,
}

pub struct ProduceResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub partitions: Vec<ProduceResponsePartition>,
}

pub struct ProduceResponsePartition {
    pub index: i32,
    pub error_code: i16,
    pub base_offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
}

pub fn parse_produce_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ProduceRequest, String> {
    let transactional_id = if version >= 3 {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    } else {
        None
    };
    let acks = reader.read_i16()?;
    let timeout_ms = reader.read_i32()?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topic_data = Vec::new();
    for _ in 0..tcount {
        let (name, topic_id) = if version >= 13 {
            let id = reader.read_uuid()?;
            let n = reader.read_flex_string(is_flexible)?;
            (n, id)
        } else {
            (reader.read_flex_string(is_flexible)?, Vec::new())
        };
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partition_data = Vec::new();
        for _ in 0..pcount {
            let index = reader.read_i32()?;
            let records = reader.read_flex_bytes(is_flexible)?;
            partition_data.push(ProduceRequestPartition { index, records });
        }
        topic_data.push(ProduceRequestTopic {
            name,
            topic_id,
            partition_data,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ProduceRequest {
        transactional_id,
        acks,
        timeout_ms,
        topic_data,
    })
}

pub fn build_produce_error_response(req: ProduceRequest, error_code: i16, version: i16) -> Vec<u8> {
    let resp = ProduceResponse {
        topics: req
            .topic_data
            .into_iter()
            .map(|t| ProduceResponseTopic {
                name: t.name,
                topic_id: t.topic_id,
                partitions: t
                    .partition_data
                    .into_iter()
                    .map(|p| ProduceResponsePartition {
                        index: p.index,
                        error_code,
                        base_offset: -1,
                        log_append_time: -1,
                        log_start_offset: -1,
                    })
                    .collect(),
            })
            .collect(),
        throttle_time_ms: 0,
    };
    resp.encode(version)
}
