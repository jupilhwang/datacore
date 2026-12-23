// ListOffsets request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl ListOffsetsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::list_offsets, version);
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
            if flexible {
                w.write_compact_array_len(t.partitions.len() as isize);
            } else {
                w.write_array_len(t.partitions.len() as isize);
            }
            for p in &t.partitions {
                w.write_i32(p.partition_index);
                w.write_i16(p.error_code);
                if version >= 1 {
                    w.write_i64(p.timestamp);
                }
                w.write_i64(p.offset);
                if version >= 4 {
                    w.write_i32(p.leader_epoch);
                }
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
    pub fn process_list_offsets(
        &mut self,
        req: ListOffsetsRequest,
        _version: i16,
    ) -> Result<ListOffsetsResponse, String> {
        let mut topics = Vec::new();
        for t in req.topics {
            let mut partitions = Vec::new();
            for p in t.partitions {
                match self
                    .storage
                    .get_partition_info(t.name.clone(), p.partition_index as isize)
                {
                    Ok(info) => {
                        let offset = if p.timestamp == -2 {
                            info.earliest_offset
                        } else {
                            info.high_watermark
                        };
                        partitions.push(ListOffsetsResponsePartition {
                            partition_index: p.partition_index,
                            error_code: 0,
                            timestamp: if p.timestamp < 0 { -1 } else { p.timestamp },
                            offset,
                            leader_epoch: -1,
                        });
                    }
                    Err(_) => partitions.push(ListOffsetsResponsePartition {
                        partition_index: p.partition_index,
                        error_code: 3,
                        timestamp: -1,
                        offset: -1,
                        leader_epoch: -1,
                    }),
                }
            }
            topics.push(ListOffsetsResponseTopic {
                name: t.name,
                partitions,
            });
        }
        Ok(ListOffsetsResponse {
            throttle_time_ms: 0,
            topics,
        })
    }
    pub fn handle_list_offsets(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::list_offsets, version);
        let req = parse_list_offsets_request(new_reader(body), version, flexible)?;
        Ok(self.process_list_offsets(req, version)?.encode(version))
    }
}

pub struct ListOffsetsRequest {
    pub replica_id: i32,
    pub isolation_level: i8,
    pub topics: Vec<ListOffsetsRequestTopic>,
}

pub struct ListOffsetsRequestTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsRequestPartition>,
}

pub struct ListOffsetsRequestPartition {
    pub partition_index: i32,
    pub timestamp: i64,
}

pub struct ListOffsetsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<ListOffsetsResponseTopic>,
}

pub struct ListOffsetsResponseTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsResponsePartition>,
}

pub struct ListOffsetsResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub timestamp: i64,
    pub offset: i64,
    pub leader_epoch: i32,
}

pub fn parse_list_offsets_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ListOffsetsRequest, String> {
    let replica_id = reader.read_i32()?;
    let isolation_level = if version >= 2 { reader.read_i8()? } else { 0 };
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let name = reader.read_flex_string(is_flexible)?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let timestamp = if version >= 0 { reader.read_i64()? } else { 0 };
            if version == 0 {
                let _max_num_offsets = reader.read_i32()?;
            }
            if version >= 4 {
                let _current_leader_epoch = reader.read_i32()?;
            }
            reader.skip_flex_tagged_fields(is_flexible)?;
            partitions.push(ListOffsetsRequestPartition {
                partition_index,
                timestamp,
            });
        }
        topics.push(ListOffsetsRequestTopic { name, partitions });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ListOffsetsRequest {
        replica_id,
        isolation_level,
        topics,
    })
}
