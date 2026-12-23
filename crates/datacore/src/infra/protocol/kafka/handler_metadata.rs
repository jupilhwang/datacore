// Metadata request/response handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{BinaryReader, BinaryWriter};

fn is_flex(version: i16) -> bool {
    version >= 9
}

impl MetadataResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flex(version);
        let mut w = new_writer();
        if version >= 3 {
            w.write_i32(self.throttle_time_ms);
        }
        write_brokers(&mut w, &self.brokers, version, flexible);
        if version >= 2 {
            w.write_nullable_string(self.cluster_id.clone());
        }
        if version >= 1 {
            w.write_i32(self.controller_id);
        }
        if flexible {
            w.write_compact_array_len(self.topics.len() as isize);
        } else {
            w.write_array_len(self.topics.len() as isize);
        }
        for t in &self.topics {
            write_topic(&mut w, t, version, flexible);
        }
        if version >= 8 {
            w.write_i32(self.cluster_authorized_ops);
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

fn write_brokers(
    w: &mut BinaryWriter,
    brokers: &[MetadataResponseBroker],
    version: i16,
    flexible: bool,
) {
    if flexible {
        w.write_compact_array_len(brokers.len() as isize);
    } else {
        w.write_array_len(brokers.len() as isize);
    }
    for b in brokers {
        w.write_i32(b.node_id);
        if flexible {
            w.write_compact_string(b.host.clone());
        } else {
            w.write_string(b.host.clone());
        }
        w.write_i32(b.port);
        if version >= 1 {
            w.write_nullable_string(b.rack.clone());
        }
        if flexible {
            w.write_tagged_fields();
        }
    }
}

fn write_topic(w: &mut BinaryWriter, t: &MetadataResponseTopic, version: i16, flexible: bool) {
    w.write_i16(t.error_code);
    if flexible {
        w.write_compact_string(t.name.clone());
    } else {
        w.write_string(t.name.clone());
    }
    if version >= 10 {
        w.write_uuid(t.topic_id.clone());
    }
    w.write_i8(if t.is_internal { 1 } else { 0 });
    if flexible {
        w.write_compact_array_len(t.partitions.len() as isize);
    } else {
        w.write_array_len(t.partitions.len() as isize);
    }
    for p in &t.partitions {
        write_partition(w, p, version, flexible);
    }
    if version >= 8 {
        w.write_i32(t.topic_authorized_ops);
    }
    if flexible {
        w.write_tagged_fields();
    }
}

fn write_partition(
    w: &mut BinaryWriter,
    p: &MetadataResponsePartition,
    version: i16,
    flexible: bool,
) {
    w.write_i16(p.error_code);
    w.write_i32(p.partition_index);
    w.write_i32(p.leader_id);
    if version >= 7 {
        w.write_i32(p.leader_epoch);
    }
    if flexible {
        w.write_compact_array_len(p.replica_nodes.len() as isize);
    } else {
        w.write_array_len(p.replica_nodes.len() as isize);
    }
    for n in &p.replica_nodes {
        w.write_i32(*n);
    }
    if flexible {
        w.write_compact_array_len(p.isr_nodes.len() as isize);
    } else {
        w.write_array_len(p.isr_nodes.len() as isize);
    }
    for n in &p.isr_nodes {
        w.write_i32(*n);
    }
    if version >= 5 {
        if flexible {
            w.write_compact_array_len(p.offline_replicas.len() as isize);
        } else {
            w.write_array_len(p.offline_replicas.len() as isize);
        }
        for n in &p.offline_replicas {
            w.write_i32(*n);
        }
    }
    if flexible {
        w.write_tagged_fields();
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_metadata(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flex(version);
        let req = parse_metadata_request(new_reader(body), version, flexible)?;
        let resp = self.process_metadata(req, version)?;
        Ok(resp.encode(version))
    }
    pub fn process_metadata(
        &mut self,
        req: MetadataRequest,
        _version: i16,
    ) -> Result<MetadataResponse, String> {
        let active = self
            .broker_registry
            .as_mut()
            .and_then(|r| r.list_active_brokers().ok())
            .unwrap_or_default();
        let active_ids: Vec<i32> = active.iter().map(|b| b.broker_id).collect();
        let brokers: Vec<MetadataResponseBroker> = if active.is_empty() {
            vec![MetadataResponseBroker {
                node_id: self.broker_id,
                host: self.host.clone(),
                port: self.broker_port,
                rack: None,
            }]
        } else {
            active
                .into_iter()
                .map(|b| MetadataResponseBroker {
                    node_id: b.broker_id,
                    host: b.host,
                    port: b.port,
                    rack: if b.rack.is_empty() {
                        None
                    } else {
                        Some(b.rack)
                    },
                })
                .collect()
        };
        let all = req.topics.is_empty();
        let topic_names: Vec<String> = if all {
            self.storage
                .list_topics()
                .unwrap_or_default()
                .into_iter()
                .map(|t| t.name)
                .collect()
        } else {
            req.topics.iter().filter_map(|t| t.name.clone()).collect()
        };
        let mut topics = Vec::new();
        for name in topic_names {
            match self.resolve_or_create_topic(name.clone(), req.allow_auto_topic_creation) {
                Ok(meta) => {
                    let replica_nodes = if active_ids.is_empty() {
                        vec![self.broker_id]
                    } else {
                        active_ids.clone()
                    };
                    let mut t = self.build_topic_metadata(
                        meta,
                        active_ids.clone(),
                        replica_nodes.clone(),
                        replica_nodes,
                    );
                    t.topic_authorized_ops = -2147483648;
                    topics.push(t);
                }
                Err(_) => topics.push(MetadataResponseTopic {
                    error_code: 3,
                    name,
                    topic_id: Vec::new(),
                    is_internal: false,
                    partitions: Vec::new(),
                    topic_authorized_ops: -2147483648,
                }),
            }
        }
        Ok(MetadataResponse {
            throttle_time_ms: 0,
            brokers,
            cluster_id: Some(self.cluster_id.clone()),
            controller_id: self.broker_id,
            topics,
            cluster_authorized_ops: -2147483648,
        })
    }
    pub fn build_broker_list(
        &mut self,
        _brokers: Vec<MetadataResponseBroker>,
        _active_broker_ids: Vec<i32>,
    ) {
    }
    pub fn resolve_or_create_topic(
        &mut self,
        topic_name: String,
        allow_auto_create: bool,
    ) -> Result<crate::domain::TopicMetadata, String> {
        match self.storage.get_topic(topic_name.clone()) {
            Ok(t) => Ok(t),
            Err(e) => {
                if !allow_auto_create {
                    return Err(e);
                }
                self.storage.create_topic(
                    topic_name,
                    1,
                    crate::domain::TopicConfig {
                        retention_ms: 604800000,
                        retention_bytes: -1,
                        segment_bytes: 1073741824,
                        cleanup_policy: "delete".to_string(),
                        min_insync_replicas: 1,
                        max_message_bytes: 1048576,
                        compression_type: "none".to_string(),
                    },
                )
            }
        }
    }
    pub fn build_topic_metadata(
        &mut self,
        topic: crate::domain::TopicMetadata,
        active_broker_ids: Vec<i32>,
        replica_nodes: Vec<i32>,
        isr_nodes: Vec<i32>,
    ) -> MetadataResponseTopic {
        let mut partitions = Vec::new();
        for p in 0..topic.partition_count.max(0) {
            let leader = replica_nodes.first().copied().unwrap_or(self.broker_id);
            let _ = &active_broker_ids;
            partitions.push(MetadataResponsePartition {
                error_code: 0,
                partition_index: p as i32,
                leader_id: leader,
                leader_epoch: 0,
                replica_nodes: if replica_nodes.is_empty() {
                    vec![self.broker_id]
                } else {
                    replica_nodes.clone()
                },
                isr_nodes: if isr_nodes.is_empty() {
                    vec![self.broker_id]
                } else {
                    isr_nodes.clone()
                },
                offline_replicas: Vec::new(),
            });
        }
        MetadataResponseTopic {
            error_code: 0,
            name: topic.name,
            topic_id: topic.topic_id,
            is_internal: topic.is_internal,
            partitions,
            topic_authorized_ops: -2147483648,
        }
    }
}

pub struct MetadataRequest {
    pub topics: Vec<MetadataRequestTopic>,
    pub allow_auto_topic_creation: bool,
    pub include_cluster_authorized_ops: bool,
    pub include_topic_authorized_ops: bool,
}

pub struct MetadataRequestTopic {
    pub topic_id: Vec<u8>,
    pub name: Option<String>,
}

pub struct MetadataResponse {
    pub throttle_time_ms: i32,
    pub brokers: Vec<MetadataResponseBroker>,
    pub cluster_id: Option<String>,
    pub controller_id: i32,
    pub topics: Vec<MetadataResponseTopic>,
    pub cluster_authorized_ops: i32,
}

pub struct MetadataResponseBroker {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

pub struct MetadataResponseTopic {
    pub error_code: i16,
    pub name: String,
    pub topic_id: Vec<u8>,
    pub is_internal: bool,
    pub partitions: Vec<MetadataResponsePartition>,
    pub topic_authorized_ops: i32,
}

pub struct MetadataResponsePartition {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
    pub offline_replicas: Vec<i32>,
}

pub fn parse_metadata_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<MetadataRequest, String> {
    let mut topics = Vec::new();
    let count = if is_flexible {
        reader.read_compact_array_len()?
    } else {
        reader.read_array_len()?
    };
    for _ in 0..count {
        let (topic_id, name) = if version >= 10 {
            let id = reader.read_uuid()?;
            let n = reader.read_flex_nullable_string(is_flexible)?;
            (id, if n.is_empty() { None } else { Some(n) })
        } else {
            let n = reader.read_flex_string(is_flexible)?;
            (Vec::new(), Some(n))
        };
        topics.push(MetadataRequestTopic { topic_id, name });
    }
    let allow_auto_topic_creation = if version >= 4 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        true
    };
    let include_cluster_authorized_ops = if version >= 8 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    let include_topic_authorized_ops = if version >= 8 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(MetadataRequest {
        topics,
        allow_auto_topic_creation,
        include_cluster_authorized_ops,
        include_topic_authorized_ops,
    })
}

pub fn encode_brokers(
    brokers: Vec<MetadataResponseBroker>,
    version: i16,
    is_flexible: bool,
    mut writer: BinaryWriter,
) {
    write_brokers(&mut writer, &brokers, version, is_flexible);
}

pub fn encode_topic(
    t: MetadataResponseTopic,
    version: i16,
    is_flexible: bool,
    mut writer: BinaryWriter,
) {
    write_topic(&mut writer, &t, version, is_flexible);
}

pub fn encode_partition(
    p: MetadataResponsePartition,
    version: i16,
    is_flexible: bool,
    mut writer: BinaryWriter,
) {
    write_partition(&mut writer, &p, version, is_flexible);
}
