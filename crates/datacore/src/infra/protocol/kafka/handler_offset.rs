// OffsetCommit / OffsetFetch request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};
use crate::service::port::offset_port::{
    OffsetCommitRequest as PortCommitRequest, OffsetFetchRequest as PortFetchRequest,
};

impl OffsetCommitResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::offset_commit, version);
        let mut w = new_writer();
        if version >= 3 {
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

impl OffsetFetchResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::offset_fetch, version);
        let mut w = new_writer();
        if version >= 3 {
            w.write_i32(self.throttle_time_ms);
        }
        if version >= 8 {
            if flexible {
                w.write_compact_array_len(self.groups.len() as isize);
            } else {
                w.write_array_len(self.groups.len() as isize);
            }
            for g in &self.groups {
                if flexible {
                    w.write_compact_string(g.group_id.clone());
                } else {
                    w.write_string(g.group_id.clone());
                }
                if flexible {
                    w.write_compact_array_len(g.topics.len() as isize);
                } else {
                    w.write_array_len(g.topics.len() as isize);
                }
                for t in &g.topics {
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
                        w.write_i64(p.committed_offset);
                        w.write_i32(p.committed_leader_epoch);
                        w.write_nullable_string(p.committed_metadata.clone());
                        w.write_i16(p.error_code);
                        if flexible {
                            w.write_tagged_fields();
                        }
                    }
                    if flexible {
                        w.write_tagged_fields();
                    }
                }
                w.write_i16(g.error_code);
                if flexible {
                    w.write_tagged_fields();
                }
            }
        } else {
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
                    w.write_i64(p.committed_offset);
                    w.write_i32(p.committed_leader_epoch);
                    w.write_nullable_string(p.committed_metadata.clone());
                    w.write_i16(p.error_code);
                    if flexible {
                        w.write_tagged_fields();
                    }
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if version >= 2 {
                w.write_i16(self.error_code);
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_offset_commit(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::offset_commit, version);
        let req = parse_offset_commit_request(new_reader(body), version, flexible)?;
        Ok(self.process_offset_commit(req, version)?.encode(version))
    }
    pub fn handle_offset_fetch(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::offset_fetch, version);
        let req = parse_offset_fetch_request(new_reader(body), version, flexible)?;
        if version >= 8 {
            self.handle_offset_fetch_v8plus(req, version)
        } else {
            self.handle_offset_fetch_legacy(req, 0, version)
        }
    }
    pub fn fetch_offsets_for_group(
        &mut self,
        g: OffsetFetchRequestGroup,
        require_stable: bool,
    ) -> OffsetFetchResponseGroup {
        let partitions: Vec<crate::domain::TopicPartition> = g
            .topics
            .iter()
            .flat_map(|t| {
                t.partitions
                    .iter()
                    .map(move |p| crate::domain::TopicPartition {
                        topic: t.name.clone(),
                        partition: *p as isize,
                    })
            })
            .collect();
        let results = self
            .offset_manager
            .fetch_offsets(PortFetchRequest {
                group_id: g.group_id.clone(),
                partitions,
                require_stable,
            })
            .map(|r| r.results)
            .unwrap_or_default();
        let grouped = group_fetch_partitions_by_topic(results);
        let mut topics: Vec<OffsetFetchResponseGroupTopic> = grouped
            .into_iter()
            .map(|(name, partitions)| OffsetFetchResponseGroupTopic { name, partitions })
            .collect();
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        OffsetFetchResponseGroup {
            group_id: g.group_id,
            topics,
            error_code: 0,
        }
    }
    pub fn handle_offset_fetch_v8plus(
        &mut self,
        req: OffsetFetchRequest,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let mut groups = Vec::new();
        for g in req.groups {
            groups.push(self.fetch_offsets_for_group(g, req.require_stable));
        }
        let resp = OffsetFetchResponse {
            throttle_time_ms: 0,
            topics: Vec::new(),
            error_code: 0,
            groups,
        };
        Ok(resp.encode(version))
    }
    pub fn handle_offset_fetch_legacy(
        &mut self,
        req: OffsetFetchRequest,
        _start_time: i64,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let partitions: Vec<crate::domain::TopicPartition> = req
            .topics
            .iter()
            .flat_map(|t| {
                t.partitions
                    .iter()
                    .map(move |p| crate::domain::TopicPartition {
                        topic: t.name.clone(),
                        partition: *p as isize,
                    })
            })
            .collect();
        let results = self
            .offset_manager
            .fetch_offsets(PortFetchRequest {
                group_id: req.group_id,
                partitions,
                require_stable: req.require_stable,
            })
            .map(|r| r.results)
            .unwrap_or_default();
        let grouped = group_fetch_partitions_by_topic(results);
        let topics = grouped
            .into_iter()
            .map(|(name, partitions)| OffsetFetchResponseTopic { name, partitions })
            .collect();
        let resp = OffsetFetchResponse {
            throttle_time_ms: 0,
            topics,
            error_code: 0,
            groups: Vec::new(),
        };
        Ok(resp.encode(version))
    }
    pub fn process_offset_commit(
        &mut self,
        req: OffsetCommitRequest,
        _version: i16,
    ) -> Result<OffsetCommitResponse, String> {
        let mut offsets = Vec::new();
        for t in &req.topics {
            for p in &t.partitions {
                offsets.push(crate::domain::PartitionOffset {
                    topic: t.name.clone(),
                    partition: p.partition_index as isize,
                    offset: p.committed_offset,
                    leader_epoch: -1,
                    metadata: p.committed_metadata.clone(),
                });
            }
        }
        let results = self
            .offset_manager
            .commit_offsets(PortCommitRequest {
                group_id: req.group_id,
                offsets,
            })
            .map(|r| r.results)
            .unwrap_or_default();
        Ok(OffsetCommitResponse {
            throttle_time_ms: 0,
            topics: build_commit_response_from_results(results),
        })
    }
    pub fn process_offset_fetch(
        &mut self,
        req: OffsetFetchRequest,
        version: i16,
    ) -> Result<OffsetFetchResponse, String> {
        let partitions: Vec<crate::domain::TopicPartition> = req
            .topics
            .iter()
            .flat_map(|t| {
                t.partitions
                    .iter()
                    .map(move |p| crate::domain::TopicPartition {
                        topic: t.name.clone(),
                        partition: *p as isize,
                    })
            })
            .collect();
        let results = self
            .offset_manager
            .fetch_offsets(PortFetchRequest {
                group_id: req.group_id,
                partitions,
                require_stable: req.require_stable,
            })
            .map(|r| r.results)
            .unwrap_or_default();
        let grouped = group_fetch_partitions_by_topic(results);
        let topics = grouped
            .into_iter()
            .map(|(name, partitions)| OffsetFetchResponseTopic { name, partitions })
            .collect();
        let _ = version;
        Ok(OffsetFetchResponse {
            throttle_time_ms: 0,
            topics,
            error_code: 0,
            groups: Vec::new(),
        })
    }
}

pub struct OffsetCommitRequest {
    pub group_id: String,
    pub topics: Vec<OffsetCommitRequestTopic>,
}

pub struct OffsetCommitRequestTopic {
    pub name: String,
    pub partitions: Vec<OffsetCommitRequestPartition>,
}

pub struct OffsetCommitRequestPartition {
    pub partition_index: i32,
    pub committed_offset: i64,
    pub committed_metadata: String,
}

pub fn parse_offset_commit_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<OffsetCommitRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    if version >= 1 {
        let _generation_id = reader.read_i32()?;
        let _member_id = reader.read_flex_string(is_flexible)?;
        if version >= 7 {
            let _group_instance_id = reader.read_flex_nullable_string(is_flexible)?;
        }
        if (2..=4).contains(&version) {
            let _retention_time = reader.read_i64()?;
        }
    }
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let name = reader.read_flex_string(is_flexible)?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let committed_offset = reader.read_i64()?;
            if version >= 6 {
                let _leader_epoch = reader.read_i32()?;
            }
            let committed_metadata = reader.read_flex_nullable_string(is_flexible)?;
            partitions.push(OffsetCommitRequestPartition {
                partition_index,
                committed_offset,
                committed_metadata,
            });
        }
        topics.push(OffsetCommitRequestTopic { name, partitions });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(OffsetCommitRequest { group_id, topics })
}

pub struct OffsetFetchRequest {
    pub group_id: String,
    pub topics: Vec<OffsetFetchRequestTopic>,
    pub groups: Vec<OffsetFetchRequestGroup>,
    pub require_stable: bool,
}

pub struct OffsetFetchRequestTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

pub struct OffsetFetchRequestGroup {
    pub group_id: String,
    pub member_id: Option<String>,
    pub member_epoch: i32,
    pub topics: Vec<OffsetFetchRequestGroupTopic>,
}

pub struct OffsetFetchRequestGroupTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

pub fn parse_offset_fetch_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<OffsetFetchRequest, String> {
    let mut groups = Vec::new();
    let mut group_id = String::new();
    let mut topics = Vec::new();
    let mut require_stable = false;
    if version >= 8 {
        let gcount = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..gcount {
            let gid = reader.read_flex_string(is_flexible)?;
            let member_id = reader.read_flex_nullable_string(is_flexible)?;
            let member_epoch = reader.read_i32()?;
            let tcount = reader.read_flex_array_len(is_flexible)?;
            let mut gtopics = Vec::new();
            for _ in 0..tcount {
                let name = reader.read_flex_string(is_flexible)?;
                let pcount = reader.read_flex_array_len(is_flexible)?;
                let mut partitions = Vec::new();
                for _ in 0..pcount {
                    partitions.push(reader.read_i32()?);
                }
                gtopics.push(OffsetFetchRequestGroupTopic { name, partitions });
            }
            if group_id.is_empty() {
                group_id = gid.clone();
            }
            groups.push(OffsetFetchRequestGroup {
                group_id: gid,
                member_id: if member_id.is_empty() {
                    None
                } else {
                    Some(member_id)
                },
                member_epoch,
                topics: gtopics,
            });
        }
        if reader.remaining() > 0 {
            require_stable = reader.read_i8()? != 0;
        }
    } else {
        group_id = reader.read_flex_string(is_flexible)?;
        let tcount = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..tcount {
            let name = reader.read_flex_string(is_flexible)?;
            let pcount = reader.read_flex_array_len(is_flexible)?;
            let mut partitions = Vec::new();
            for _ in 0..pcount {
                partitions.push(reader.read_i32()?);
            }
            topics.push(OffsetFetchRequestTopic { name, partitions });
        }
        if version >= 7 && reader.remaining() > 0 {
            require_stable = reader.read_i8()? != 0;
        }
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(OffsetFetchRequest {
        group_id,
        topics,
        groups,
        require_stable,
    })
}

pub struct OffsetCommitResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<OffsetCommitResponseTopic>,
}

pub struct OffsetCommitResponseTopic {
    pub name: String,
    pub partitions: Vec<OffsetCommitResponsePartition>,
}

pub struct OffsetCommitResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
}

pub struct OffsetFetchResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<OffsetFetchResponseTopic>,
    pub error_code: i16,
    pub groups: Vec<OffsetFetchResponseGroup>,
}

pub struct OffsetFetchResponseTopic {
    pub name: String,
    pub partitions: Vec<OffsetFetchResponsePartition>,
}

pub struct OffsetFetchResponsePartition {
    pub partition_index: i32,
    pub committed_offset: i64,
    pub committed_leader_epoch: i32,
    pub committed_metadata: Option<String>,
    pub error_code: i16,
}

pub struct OffsetFetchResponseGroup {
    pub group_id: String,
    pub topics: Vec<OffsetFetchResponseGroupTopic>,
    pub error_code: i16,
}

pub struct OffsetFetchResponseGroupTopic {
    pub name: String,
    pub partitions: Vec<OffsetFetchResponsePartition>,
}

pub fn build_commit_response_from_results(
    results: Vec<crate::service::port::OffsetCommitResult>,
) -> Vec<OffsetCommitResponseTopic> {
    let mut map: std::collections::HashMap<String, Vec<OffsetCommitResponsePartition>> =
        std::collections::HashMap::new();
    for r in results {
        map.entry(r.topic)
            .or_default()
            .push(OffsetCommitResponsePartition {
                partition_index: r.partition as i32,
                error_code: r.error_code,
            });
    }
    map.into_iter()
        .map(|(name, partitions)| OffsetCommitResponseTopic { name, partitions })
        .collect()
}

pub fn build_fetch_response_from_results(
    results: Vec<crate::service::port::OffsetFetchResult>,
) -> Vec<OffsetFetchResponsePartition> {
    results
        .into_iter()
        .map(|r| OffsetFetchResponsePartition {
            partition_index: r.partition as i32,
            committed_offset: r.committed_offset,
            committed_leader_epoch: r.committed_leader_epoch,
            committed_metadata: if r.metadata.is_empty() {
                None
            } else {
                Some(r.metadata)
            },
            error_code: r.error_code,
        })
        .collect()
}

pub fn group_fetch_partitions_by_topic(
    results: Vec<crate::service::port::OffsetFetchResult>,
) -> std::collections::HashMap<String, Vec<OffsetFetchResponsePartition>> {
    let mut map: std::collections::HashMap<String, Vec<OffsetFetchResponsePartition>> =
        std::collections::HashMap::new();
    for r in results {
        let topic = r.topic.clone();
        map.entry(topic)
            .or_default()
            .push(OffsetFetchResponsePartition {
                partition_index: r.partition as i32,
                committed_offset: r.committed_offset,
                committed_leader_epoch: r.committed_leader_epoch,
                committed_metadata: if r.metadata.is_empty() {
                    None
                } else {
                    Some(r.metadata)
                },
                error_code: r.error_code,
            });
    }
    map
}
