// Transaction protocol handling.

use crate::infra::protocol::kafka::codec::new_reader;
use crate::infra::protocol::kafka::{
    request::is_flexible_version, AddOffsetsToTxnResponse, AddPartitionsToTxnResponse,
    AddPartitionsToTxnResult, ApiKey, EndTxnResponse, ErrorCode, InitProducerIdResponse,
    TxnOffsetCommitResponse, TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
    WriteTxnMarkerPartitionResult, WriteTxnMarkerResult, WriteTxnMarkerTopicResult,
    WriteTxnMarkersResponse,
};

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_init_producer_id(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::init_producer_id, version);
        let req =
            crate::infra::protocol::kafka::transaction_parser::parse_init_producer_id_request(
                new_reader(body),
                version,
                flexible,
            )?;
        Ok(self.process_init_producer_id(req, version)?.encode(version))
    }
    pub fn handle_add_partitions_to_txn(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::add_partitions_to_txn, version);
        let req =
            crate::infra::protocol::kafka::transaction_parser::parse_add_partitions_to_txn_request(
                new_reader(body),
                version,
                flexible,
            )?;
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
        let error_code = if let Some(coord) = self.txn_coordinator.as_mut() {
            match coord.add_partitions_to_txn(
                req.transactional_id.clone(),
                req.producer_id,
                req.producer_epoch,
                partitions,
            ) {
                Ok(()) => 0,
                Err(_) => ErrorCode::invalid_producer_epoch as i16,
            }
        } else {
            0
        };
        let resp = if error_code == 0 {
            AddPartitionsToTxnResponse {
                throttle_time_ms: 0,
                results: req
                    .topics
                    .iter()
                    .map(|t| AddPartitionsToTxnResult {
                        name: t.name.clone(),
                        partitions: t
                            .partitions
                            .iter()
                            .map(|p| {
                                crate::infra::protocol::kafka::AddPartitionsToTxnPartitionResult {
                                    partition_index: *p,
                                    error_code: 0,
                                }
                            })
                            .collect(),
                    })
                    .collect(),
            }
        } else {
            build_add_partitions_error_response(req, ErrorCode::invalid_producer_epoch)
        };
        Ok(resp.encode(version))
    }
    pub fn handle_end_txn(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::end_txn, version);
        let req = crate::infra::protocol::kafka::transaction_parser::parse_end_txn_request(
            new_reader(body),
            version,
            flexible,
        )?;
        let error_code = if let Some(coord) = self.txn_coordinator.as_mut() {
            let result = if req.transaction_result {
                crate::domain::TransactionResult::commit
            } else {
                crate::domain::TransactionResult::abort
            };
            match coord.end_txn(
                req.transactional_id.clone(),
                req.producer_id,
                req.producer_epoch,
                result,
            ) {
                Ok(()) => 0,
                Err(_) => ErrorCode::invalid_producer_epoch as i16,
            }
        } else {
            0
        };
        Ok(EndTxnResponse {
            throttle_time_ms: 0,
            error_code,
        }
        .encode(version))
    }
    pub fn handle_add_offsets_to_txn(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::add_offsets_to_txn, version);
        let req =
            crate::infra::protocol::kafka::transaction_parser::parse_add_offsets_to_txn_request(
                new_reader(body),
                version,
                flexible,
            )?;
        let error_code = if let Some(coord) = self.txn_coordinator.as_mut() {
            match coord.add_offsets_to_txn(
                req.transactional_id.clone(),
                req.producer_id,
                req.producer_epoch,
                req.group_id.clone(),
            ) {
                Ok(()) => 0,
                Err(_) => ErrorCode::invalid_producer_epoch as i16,
            }
        } else {
            0
        };
        Ok(AddOffsetsToTxnResponse {
            throttle_time_ms: 0,
            error_code,
        }
        .encode(version))
    }
    pub fn handle_write_txn_markers(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::write_txn_markers, version);
        let req =
            crate::infra::protocol::kafka::transaction_parser::parse_write_txn_markers_request(
                new_reader(body),
                version,
                flexible,
            )?;
        let domain_markers = convert_to_domain_markers(req.markers.clone());
        let results = if let Some(coord) = self.txn_coordinator.as_mut() {
            coord.write_txn_markers(domain_markers)
        } else {
            Vec::new()
        };
        let resp_results = if results.is_empty() {
            req.markers
                .iter()
                .map(|m| WriteTxnMarkerResult {
                    producer_id: m.producer_id,
                    topics: m
                        .topics
                        .iter()
                        .map(|t| WriteTxnMarkerTopicResult {
                            name: t.name.clone(),
                            partitions: t
                                .partition_indexes
                                .iter()
                                .map(|p| WriteTxnMarkerPartitionResult {
                                    partition_index: *p,
                                    error_code: 0,
                                })
                                .collect(),
                        })
                        .collect(),
                })
                .collect()
        } else {
            results
                .into_iter()
                .map(|r| WriteTxnMarkerResult {
                    producer_id: r.producer_id,
                    topics: r
                        .topics
                        .into_iter()
                        .map(|t| WriteTxnMarkerTopicResult {
                            name: t.name,
                            partitions: t
                                .partitions
                                .into_iter()
                                .map(|p| WriteTxnMarkerPartitionResult {
                                    partition_index: p.partition as i32,
                                    error_code: p.error_code,
                                })
                                .collect(),
                        })
                        .collect(),
                })
                .collect()
        };
        Ok(WriteTxnMarkersResponse {
            markers: resp_results,
        }
        .encode(version))
    }
    pub fn write_single_txn_marker(
        &mut self,
        marker: crate::infra::protocol::kafka::WriteTxnMarker,
    ) -> crate::infra::protocol::kafka::WriteTxnMarkerResult {
        let topics = marker
            .topics
            .iter()
            .map(|t| WriteTxnMarkerTopicResult {
                name: t.name.clone(),
                partitions: t
                    .partition_indexes
                    .iter()
                    .map(|p| WriteTxnMarkerPartitionResult {
                        partition_index: *p,
                        error_code: self.write_txn_marker_to_partition(
                            t.name.clone(),
                            *p,
                            marker.producer_id,
                            marker.producer_epoch,
                            marker.transaction_result,
                            marker.coordinator_epoch,
                        ),
                    })
                    .collect(),
            })
            .collect();
        WriteTxnMarkerResult {
            producer_id: marker.producer_id,
            topics,
        }
    }
    pub fn write_txn_marker_to_partition(
        &mut self,
        topic: String,
        partition_index: i32,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
        _coordinator_epoch: i32,
    ) -> i16 {
        let records = build_txn_control_records(producer_id, producer_epoch, committed);
        match self
            .storage
            .append(topic, partition_index as isize, records, -1)
        {
            Ok(_) => 0,
            Err(_) => ErrorCode::unknown_topic_or_partition as i16,
        }
    }
    pub fn handle_txn_offset_commit(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::txn_offset_commit, version);
        let req =
            crate::infra::protocol::kafka::transaction_parser::parse_txn_offset_commit_request(
                new_reader(body),
                version,
                flexible,
            )?;
        let mut offsets = Vec::new();
        for t in &req.topics {
            for p in &t.partitions {
                offsets.push(crate::domain::PartitionOffset {
                    topic: t.name.clone(),
                    partition: p.partition_index as isize,
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p.committed_metadata.clone(),
                });
            }
        }
        match self.storage.commit_offsets(req.group_id.clone(), offsets) {
            Ok(()) => Ok(build_txn_offset_commit_success_response(req, version)),
            Err(_) => Ok(build_txn_offset_commit_error_response(
                req,
                ErrorCode::unknown_server_error as i16,
                version,
            )),
        }
    }
    pub fn process_init_producer_id(
        &mut self,
        req: crate::infra::protocol::kafka::InitProducerIdRequest,
        _version: i16,
    ) -> Result<crate::infra::protocol::kafka::InitProducerIdResponse, String> {
        if let Some(coord) = self.txn_coordinator.as_mut() {
            match coord.init_producer_id(
                req.transactional_id.clone(),
                req.transaction_timeout_ms,
                req.producer_id,
                req.producer_epoch,
            ) {
                Ok(res) => {
                    return Ok(InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: 0,
                        producer_id: res.producer_id,
                        producer_epoch: res.producer_epoch,
                    })
                }
                Err(_) => {
                    return Ok(InitProducerIdResponse {
                        throttle_time_ms: 0,
                        error_code: ErrorCode::invalid_producer_epoch as i16,
                        producer_id: -1,
                        producer_epoch: -1,
                    })
                }
            }
        }
        Ok(build_fallback_producer_id_response(req))
    }
}

pub fn convert_to_domain_markers(
    markers: Vec<crate::infra::protocol::kafka::WriteTxnMarker>,
) -> Vec<crate::domain::WriteTxnMarker> {
    markers
        .into_iter()
        .map(|m| crate::domain::WriteTxnMarker {
            producer_id: m.producer_id,
            producer_epoch: m.producer_epoch,
            transaction_result: if m.transaction_result {
                crate::domain::TransactionResult::commit
            } else {
                crate::domain::TransactionResult::abort
            },
            topics: m
                .topics
                .into_iter()
                .map(|t| crate::domain::WriteTxnMarkerTopic {
                    name: t.name,
                    partitions: t
                        .partition_indexes
                        .into_iter()
                        .map(|p| p as isize)
                        .collect(),
                })
                .collect(),
        })
        .collect()
}

pub fn build_txn_control_records(
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) -> Vec<crate::domain::Record> {
    let mut key = Vec::new();
    key.extend_from_slice(&producer_id.to_be_bytes());
    key.extend_from_slice(&producer_epoch.to_be_bytes());
    vec![crate::domain::Record {
        key,
        value: Vec::new(),
        headers: std::collections::HashMap::new(),
        timestamp: 0,
        compression_type: 0,
        is_control_record: true,
        control_type: if committed {
            crate::domain::ControlRecordType::commit
        } else {
            crate::domain::ControlRecordType::abort
        },
        producer_id,
        producer_epoch,
    }]
}

pub fn build_txn_offset_commit_error_response(
    req: crate::infra::protocol::kafka::TxnOffsetCommitRequest,
    error_code: i16,
    version: i16,
) -> Vec<u8> {
    let resp = TxnOffsetCommitResponse {
        throttle_time_ms: 0,
        topics: req
            .topics
            .into_iter()
            .map(|t| TxnOffsetCommitResponseTopic {
                name: t.name,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| TxnOffsetCommitResponsePartition {
                        partition_index: p.partition_index,
                        error_code,
                    })
                    .collect(),
            })
            .collect(),
    };
    resp.encode(version)
}

pub fn build_txn_offset_commit_success_response(
    req: crate::infra::protocol::kafka::TxnOffsetCommitRequest,
    version: i16,
) -> Vec<u8> {
    build_txn_offset_commit_error_response(req, 0, version)
}

pub fn build_add_partitions_error_response(
    req: crate::infra::protocol::kafka::AddPartitionsToTxnRequest,
    error_code: crate::infra::protocol::kafka::ErrorCode,
) -> crate::infra::protocol::kafka::AddPartitionsToTxnResponse {
    AddPartitionsToTxnResponse {
        throttle_time_ms: 0,
        results: req
            .topics
            .into_iter()
            .map(|t| AddPartitionsToTxnResult {
                name: t.name,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(
                        |p| crate::infra::protocol::kafka::AddPartitionsToTxnPartitionResult {
                            partition_index: p,
                            error_code: error_code as i16,
                        },
                    )
                    .collect(),
            })
            .collect(),
    }
}

pub fn build_fallback_producer_id_response(
    req: crate::infra::protocol::kafka::InitProducerIdRequest,
) -> crate::infra::protocol::kafka::InitProducerIdResponse {
    InitProducerIdResponse {
        throttle_time_ms: 0,
        error_code: 0,
        producer_id: if req.producer_id > 0 {
            req.producer_id
        } else {
            1000
        },
        producer_epoch: if req.producer_epoch >= 0 {
            req.producer_epoch
        } else {
            0
        },
    }
}
