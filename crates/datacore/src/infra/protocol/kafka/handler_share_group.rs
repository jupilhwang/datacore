// Share group protocol handling.

use crate::infra::protocol::kafka::codec::new_reader;

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_share_group_heartbeat(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req =
            crate::infra::protocol::kafka::share_group_parser::parse_share_group_heartbeat_request(
                new_reader(body),
                version,
                true,
            )?;
        let port_req = crate::service::port::ShareGroupHeartbeatRequest {
            group_id: req.group_id,
            member_id: req.member_id,
            member_epoch: req.member_epoch,
            rack_id: req.rack_id,
            subscribed_topic_names: req.subscribed_topic_names,
        };
        let port_resp = if let Some(coord) = self.share_group_coordinator.as_mut() {
            coord.heartbeat(port_req)
        } else {
            crate::service::port::ShareGroupHeartbeatResponse {
                error_code: 0,
                error_message: String::new(),
                member_id: "member-1".to_string(),
                member_epoch: 1,
                heartbeat_interval: 3000,
                assignment: Vec::new(),
                should_compute_assignment: false,
            }
        };
        let assignment = if port_resp.assignment.is_empty() {
            None
        } else {
            Some(crate::infra::protocol::kafka::ShareGroupAssignment {
                topic_partitions: port_resp
                    .assignment
                    .into_iter()
                    .map(
                        |a| crate::infra::protocol::kafka::ShareGroupTopicPartitions {
                            topic_id: a.topic_id,
                            partitions: a.partitions,
                        },
                    )
                    .collect(),
            })
        };
        let resp = crate::infra::protocol::kafka::ShareGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: port_resp.error_code,
            error_message: port_resp.error_message,
            member_id: port_resp.member_id,
            member_epoch: port_resp.member_epoch,
            heartbeat_interval_ms: port_resp.heartbeat_interval,
            assignment,
        };
        Ok(resp.encode(version))
    }
    pub fn handle_share_fetch(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let req = crate::infra::protocol::kafka::share_group_parser::parse_share_fetch_request(
            new_reader(body),
            version,
            true,
        )?;
        let mut responses = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            let mut partitions = Vec::new();
            for p in t.partitions {
                let acquired = if let Some(coord) = self.share_group_coordinator.as_mut() {
                    coord.acquire_records(
                        req.group_id.clone(),
                        req.member_id.clone(),
                        topic_name.clone(),
                        p.partition_index,
                        100,
                    )
                } else {
                    Vec::new()
                };
                let acquired_records = acquired
                    .into_iter()
                    .map(|a| crate::infra::protocol::kafka::ShareAcquiredRecords {
                        first_offset: a.offset,
                        last_offset: a.offset,
                        delivery_count: a.delivery_count as i16,
                    })
                    .collect();
                partitions.push(crate::infra::protocol::kafka::ShareFetchPartitionResponse {
                    partition_index: p.partition_index,
                    error_code: 0,
                    error_message: String::new(),
                    acknowledge_error_code: 0,
                    acknowledge_error_message: String::new(),
                    current_leader: crate::infra::protocol::kafka::ShareLeaderIdAndEpoch {
                        leader_id: self.broker_id,
                        leader_epoch: 0,
                    },
                    records: Vec::new(),
                    acquired_records,
                });
            }
            responses.push(crate::infra::protocol::kafka::ShareFetchTopicResponse {
                topic_id: t.topic_id,
                partitions,
            });
        }
        let resp = crate::infra::protocol::kafka::ShareFetchResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: String::new(),
            acquisition_lock_timeout_ms: 30000,
            responses,
            node_endpoints: Vec::new(),
        };
        Ok(resp.encode(version))
    }
    pub fn handle_share_acknowledge(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let req =
            crate::infra::protocol::kafka::share_group_parser::parse_share_acknowledge_request(
                new_reader(body),
                version,
                true,
            )?;
        let mut responses = Vec::new();
        for t in req.topics {
            let topic_name = self
                .storage
                .get_topic_by_id(t.topic_id.clone())
                .map(|m| m.name)
                .unwrap_or_else(|_| String::from_utf8_lossy(&t.topic_id).to_string());
            let mut partitions = Vec::new();
            for p in t.partitions {
                let mut error_code = 0i16;
                for batch in p.acknowledgement_batches {
                    let ack_type = batch.acknowledge_types.first().copied().unwrap_or(1);
                    let domain_batch = crate::domain::AcknowledgementBatch {
                        topic_name: topic_name.clone(),
                        partition: p.partition_index,
                        first_offset: batch.first_offset,
                        last_offset: batch.last_offset,
                        acknowledge_type: match ack_type {
                            2 => crate::domain::AcknowledgeType::release,
                            3 => crate::domain::AcknowledgeType::reject,
                            _ => crate::domain::AcknowledgeType::accept,
                        },
                        gap_offsets: Vec::new(),
                    };
                    if let Some(coord) = self.share_group_coordinator.as_mut() {
                        let res = coord.acknowledge_records(
                            req.group_id.clone(),
                            req.member_id.clone(),
                            domain_batch,
                        );
                        if res.error_code != 0 {
                            error_code = res.error_code;
                        }
                    }
                }
                partitions.push(
                    crate::infra::protocol::kafka::ShareAcknowledgePartitionResponse {
                        partition_index: p.partition_index,
                        error_code,
                        error_message: String::new(),
                        current_leader: crate::infra::protocol::kafka::ShareLeaderIdAndEpoch {
                            leader_id: self.broker_id,
                            leader_epoch: 0,
                        },
                    },
                );
            }
            responses.push(
                crate::infra::protocol::kafka::ShareAcknowledgeTopicResponse {
                    topic_id: t.topic_id,
                    partitions,
                },
            );
        }
        let resp = crate::infra::protocol::kafka::ShareAcknowledgeResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: String::new(),
            responses,
            node_endpoints: Vec::new(),
        };
        Ok(resp.encode(version))
    }
    pub fn get_share_group_coordinator(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ShareGroupCoordinatorPort>> {
        None
    }
}
