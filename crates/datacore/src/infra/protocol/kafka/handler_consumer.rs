// Consumer group protocol request handling.

use crate::infra::protocol::kafka::codec::new_reader;
use crate::infra::protocol::kafka::{
    request::is_flexible_version, ApiKey, ConsumerGroupDescribeRequest,
    ConsumerGroupDescribeResponse, ConsumerGroupDescribeResponseGroup,
    ConsumerGroupHeartbeatAssignment, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, ConsumerGroupHeartbeatResponseTopicPartition, HeartbeatRequest,
    HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, JoinGroupResponseMember,
    LeaveGroupRequest, LeaveGroupResponse, LeaveGroupResponseMember, SyncGroupRequest,
    SyncGroupResponse,
};

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_join_group(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::join_group, version);
        let req = crate::infra::protocol::kafka::consumer_parser::parse_join_group_request(
            new_reader(body),
            version,
            flexible,
        )?;
        Ok(self.process_join_group(req, version)?.encode(version))
    }
    pub fn handle_sync_group(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::sync_group, version);
        let req = crate::infra::protocol::kafka::consumer_parser::parse_sync_group_request(
            new_reader(body),
            version,
            flexible,
        )?;
        Ok(self.process_sync_group(req, version)?.encode(version))
    }
    pub fn handle_heartbeat(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::heartbeat, version);
        let req = crate::infra::protocol::kafka::consumer_parser::parse_heartbeat_request(
            new_reader(body),
            version,
            flexible,
        )?;
        Ok(self.process_heartbeat(req, version)?.encode(version))
    }
    pub fn handle_leave_group(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::leave_group, version);
        let req = crate::infra::protocol::kafka::consumer_parser::parse_leave_group_request(
            new_reader(body),
            version,
            flexible,
        )?;
        Ok(self.process_leave_group(req, version)?.encode(version))
    }
    pub fn handle_consumer_group_heartbeat(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::consumer_group_heartbeat, version);
        let req =
            crate::infra::protocol::kafka::consumer_parser::parse_consumer_group_heartbeat_request(
                new_reader(body),
                version,
                flexible,
            )?;
        Ok(self
            .process_consumer_group_heartbeat(req, version)?
            .encode(version))
    }
    pub fn handle_consumer_group_describe(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::consumer_group_describe, version);
        let req =
            crate::infra::protocol::kafka::consumer_parser::parse_consumer_group_describe_request(
                new_reader(body),
                version,
                flexible,
            )?;
        Ok(self
            .process_consumer_group_describe(req, version)?
            .encode(version))
    }
    pub fn process_consumer_group_heartbeat(
        &mut self,
        req: ConsumerGroupHeartbeatRequest,
        _version: i16,
    ) -> Result<ConsumerGroupHeartbeatResponse, String> {
        let member_id = if req.member_id.is_empty() {
            "member-1".to_string()
        } else {
            req.member_id
        };
        let assignment = if req.topic_partitions.is_empty() {
            None
        } else {
            Some(ConsumerGroupHeartbeatAssignment {
                topic_partitions: req
                    .topic_partitions
                    .into_iter()
                    .map(|tp| ConsumerGroupHeartbeatResponseTopicPartition {
                        topic_id: tp.topic_id,
                        partitions: tp.partitions,
                    })
                    .collect(),
            })
        };
        Ok(ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            member_id: Some(member_id),
            member_epoch: 1,
            heartbeat_interval_ms: 3000,
            assignment,
        })
    }
    pub fn process_join_group(
        &mut self,
        req: JoinGroupRequest,
        _version: i16,
    ) -> Result<JoinGroupResponse, String> {
        let member_id = if req.member_id.is_empty() {
            "member-1".to_string()
        } else {
            req.member_id
        };
        let protocol_name = req.protocols.first().map(|p| p.name.clone());
        let metadata = req
            .protocols
            .first()
            .map(|p| p.metadata.clone())
            .unwrap_or_default();
        let members = vec![JoinGroupResponseMember {
            member_id: member_id.clone(),
            group_instance_id: req.group_instance_id,
            metadata,
        }];
        Ok(JoinGroupResponse {
            throttle_time_ms: 0,
            error_code: 0,
            generation_id: 1,
            protocol_type: Some(req.protocol_type),
            protocol_name,
            leader: member_id.clone(),
            skip_assignment: false,
            member_id,
            members,
        })
    }
    pub fn process_sync_group(
        &mut self,
        req: SyncGroupRequest,
        _version: i16,
    ) -> Result<SyncGroupResponse, String> {
        let assignment = req
            .assignments
            .iter()
            .find(|a| a.member_id == req.member_id)
            .map(|a| a.assignment.clone())
            .unwrap_or_default();
        Ok(SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: 0,
            protocol_type: req.protocol_type,
            protocol_name: req.protocol_name,
            assignment,
        })
    }
    pub fn process_heartbeat(
        &mut self,
        _req: HeartbeatRequest,
        _version: i16,
    ) -> Result<HeartbeatResponse, String> {
        Ok(HeartbeatResponse {
            throttle_time_ms: 0,
            error_code: 0,
        })
    }
    pub fn process_leave_group(
        &mut self,
        req: LeaveGroupRequest,
        _version: i16,
    ) -> Result<LeaveGroupResponse, String> {
        let members = req
            .members
            .into_iter()
            .map(|m| LeaveGroupResponseMember {
                member_id: m.member_id,
                group_instance_id: m.group_instance_id,
                error_code: 0,
            })
            .collect();
        Ok(LeaveGroupResponse {
            throttle_time_ms: 0,
            error_code: 0,
            members,
        })
    }
    pub fn process_consumer_group_describe(
        &mut self,
        req: ConsumerGroupDescribeRequest,
        _version: i16,
    ) -> Result<ConsumerGroupDescribeResponse, String> {
        let groups = req
            .group_ids
            .into_iter()
            .map(|group_id| ConsumerGroupDescribeResponseGroup {
                error_code: 0,
                error_message: None,
                group_id,
                group_state: "Stable".to_string(),
                group_epoch: 1,
                assignment_epoch: 1,
                assignor_name: "range".to_string(),
                members: Vec::new(),
                authorized_operations: -2147483648,
            })
            .collect();
        Ok(ConsumerGroupDescribeResponse {
            throttle_time_ms: 0,
            groups,
        })
    }
}
