// DescribeTopicPartitions request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::BinaryReader;

impl DescribeTopicPartitionsResponse {
    pub fn encode(&self, _version: i16) -> Vec<u8> {
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_compact_array_len(self.topics.len() as isize);
        for t in &self.topics {
            w.write_i16(t.error_code);
            w.write_compact_nullable_string(t.name.clone());
            w.write_uuid(t.topic_id.clone());
            w.write_i8(if t.is_internal { 1 } else { 0 });
            w.write_compact_array_len(t.partitions.len() as isize);
            for p in &t.partitions {
                w.write_i16(p.error_code);
                w.write_i32(p.partition_index);
                w.write_i32(p.leader_id);
                w.write_i32(p.leader_epoch);
                w.write_compact_array_len(p.replica_nodes.len() as isize);
                for n in &p.replica_nodes {
                    w.write_i32(*n);
                }
                w.write_compact_array_len(p.isr_nodes.len() as isize);
                for n in &p.isr_nodes {
                    w.write_i32(*n);
                }
                match &p.eligible_leader_replicas {
                    Some(v) => {
                        w.write_compact_array_len(v.len() as isize);
                        for n in v {
                            w.write_i32(*n);
                        }
                    }
                    None => w.write_compact_array_len(-1),
                }
                match &p.last_known_elr {
                    Some(v) => {
                        w.write_compact_array_len(v.len() as isize);
                        for n in v {
                            w.write_i32(*n);
                        }
                    }
                    None => w.write_compact_array_len(-1),
                }
                w.write_compact_array_len(p.offline_replicas.len() as isize);
                for n in &p.offline_replicas {
                    w.write_i32(*n);
                }
                w.write_tagged_fields();
            }
            w.write_i32(t.topic_authorized_operations);
            w.write_tagged_fields();
        }
        match &self.next_cursor {
            Some(c) => {
                w.write_i8(1);
                w.write_compact_string(c.topic_name.clone());
                w.write_i32(c.partition_index);
            }
            None => w.write_i8(0),
        }
        w.write_tagged_fields();
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_topic_partitions(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req = parse_describe_topic_partitions_request(new_reader(body), version)?;
        Ok(self
            .process_describe_topic_partitions(req, version)?
            .encode(version))
    }
    pub fn process_describe_topic_partitions(
        &mut self,
        req: DescribeTopicPartitionsRequest,
        _version: i16,
    ) -> Result<DescribeTopicPartitionsResponse, String> {
        let mut topics = Vec::new();
        for t in req.topics {
            match self.storage.get_topic(t.name.clone()) {
                Ok(meta) => {
                    let mut partitions = Vec::new();
                    let limit = if req.response_partition_limit > 0 {
                        req.response_partition_limit as isize
                    } else {
                        meta.partition_count
                    };
                    for p in 0..meta.partition_count.min(limit).max(0) {
                        partitions.push(DescribeTopicPartitionsPartition {
                            error_code: 0,
                            partition_index: p as i32,
                            leader_id: self.broker_id,
                            leader_epoch: 0,
                            replica_nodes: vec![self.broker_id],
                            isr_nodes: vec![self.broker_id],
                            eligible_leader_replicas: None,
                            last_known_elr: None,
                            offline_replicas: Vec::new(),
                        });
                    }
                    topics.push(DescribeTopicPartitionsTopicResp {
                        error_code: 0,
                        name: Some(t.name),
                        topic_id: meta.topic_id,
                        is_internal: meta.is_internal,
                        partitions,
                        topic_authorized_operations: -2147483648,
                    });
                }
                Err(_) => topics.push(DescribeTopicPartitionsTopicResp {
                    error_code: 3,
                    name: Some(t.name),
                    topic_id: Vec::new(),
                    is_internal: false,
                    partitions: Vec::new(),
                    topic_authorized_operations: -2147483648,
                }),
            }
        }
        Ok(DescribeTopicPartitionsResponse {
            throttle_time_ms: 0,
            topics,
            next_cursor: None,
        })
    }
}

pub struct DescribeTopicPartitionsRequest {
    pub topics: Vec<DescribeTopicPartitionsTopicReq>,
    pub response_partition_limit: i32,
    pub cursor: Option<DescribeTopicPartitionsCursor>,
}

pub struct DescribeTopicPartitionsTopicReq {
    pub name: String,
}

#[derive(Clone)]
pub struct DescribeTopicPartitionsCursor {
    pub topic_name: String,
    pub partition_index: i32,
}

pub struct DescribeTopicPartitionsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<DescribeTopicPartitionsTopicResp>,
    pub next_cursor: Option<DescribeTopicPartitionsCursor>,
}

pub struct DescribeTopicPartitionsTopicResp {
    pub error_code: i16,
    pub name: Option<String>,
    pub topic_id: Vec<u8>,
    pub is_internal: bool,
    pub partitions: Vec<DescribeTopicPartitionsPartition>,
    pub topic_authorized_operations: i32,
}

pub struct DescribeTopicPartitionsPartition {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
    pub eligible_leader_replicas: Option<Vec<i32>>,
    pub last_known_elr: Option<Vec<i32>>,
    pub offline_replicas: Vec<i32>,
}

pub fn parse_describe_topic_partitions_request(
    mut reader: BinaryReader,
    _version: i16,
) -> Result<DescribeTopicPartitionsRequest, String> {
    let count = reader.read_compact_array_len()?;
    let mut topics = Vec::new();
    for _ in 0..count {
        let name = reader.read_compact_string()?;
        reader.skip_tagged_fields()?;
        topics.push(DescribeTopicPartitionsTopicReq { name });
    }
    let response_partition_limit = reader.read_i32()?;
    let cursor = if reader.remaining() > 0 && reader.read_i8()? != 0 {
        let topic_name = reader.read_compact_string()?;
        let partition_index = reader.read_i32()?;
        Some(DescribeTopicPartitionsCursor {
            topic_name,
            partition_index,
        })
    } else {
        None
    };
    reader.skip_tagged_fields()?;
    Ok(DescribeTopicPartitionsRequest {
        topics,
        response_partition_limit,
        cursor,
    })
}
