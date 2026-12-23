// Consumer group protocol request parsers.

use crate::infra::protocol::kafka::{
    BinaryReader, ConsumerGroupDescribeRequest, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatTopicPartition, HeartbeatRequest, JoinGroupRequest,
    JoinGroupRequestProtocol, LeaveGroupMember, LeaveGroupRequest, SyncGroupRequest,
    SyncGroupRequestAssignment,
};

pub fn parse_join_group_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<JoinGroupRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let session_timeout_ms = reader.read_i32()?;
    let rebalance_timeout_ms = if version >= 1 {
        reader.read_i32()?
    } else {
        session_timeout_ms
    };
    let member_id = reader.read_flex_string(is_flexible)?;
    let group_instance_id = if version >= 5 {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    } else {
        None
    };
    let protocol_type = reader.read_flex_string(is_flexible)?;
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut protocols = Vec::new();
    for _ in 0..count {
        let name = reader.read_flex_string(is_flexible)?;
        let metadata = reader.read_flex_bytes(is_flexible)?;
        protocols.push(JoinGroupRequestProtocol { name, metadata });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(JoinGroupRequest {
        group_id,
        session_timeout_ms,
        rebalance_timeout_ms,
        member_id,
        group_instance_id,
        protocol_type,
        protocols,
    })
}

pub fn parse_sync_group_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<SyncGroupRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let generation_id = reader.read_i32()?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let group_instance_id = if version >= 3 {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    } else {
        None
    };
    let (protocol_type, protocol_name) = if version >= 5 {
        let pt = reader.read_flex_nullable_string(is_flexible)?;
        let pn = reader.read_flex_nullable_string(is_flexible)?;
        (
            if pt.is_empty() { None } else { Some(pt) },
            if pn.is_empty() { None } else { Some(pn) },
        )
    } else {
        (None, None)
    };
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut assignments = Vec::new();
    for _ in 0..count {
        let member_id = reader.read_flex_string(is_flexible)?;
        let assignment = reader.read_flex_bytes(is_flexible)?;
        assignments.push(SyncGroupRequestAssignment {
            member_id,
            assignment,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(SyncGroupRequest {
        group_id,
        generation_id,
        member_id,
        group_instance_id,
        protocol_type,
        protocol_name,
        assignments,
    })
}

pub fn parse_heartbeat_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<HeartbeatRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let generation_id = reader.read_i32()?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let group_instance_id = if version >= 3 {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    } else {
        None
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(HeartbeatRequest {
        group_id,
        generation_id,
        member_id,
        group_instance_id,
    })
}

pub fn parse_leave_group_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<LeaveGroupRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let mut members = Vec::new();
    let mut member_id = String::new();
    if version >= 3 {
        let count = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..count {
            let mid = reader.read_flex_string(is_flexible)?;
            let gid = reader.read_flex_nullable_string(is_flexible)?;
            let reason = reader.read_flex_nullable_string(is_flexible)?;
            members.push(LeaveGroupMember {
                member_id: mid.clone(),
                group_instance_id: if gid.is_empty() { None } else { Some(gid) },
                reason: if reason.is_empty() {
                    None
                } else {
                    Some(reason)
                },
            });
            if member_id.is_empty() {
                member_id = mid;
            }
        }
    } else {
        member_id = reader.read_flex_string(is_flexible)?;
        members.push(LeaveGroupMember {
            member_id: member_id.clone(),
            group_instance_id: None,
            reason: None,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(LeaveGroupRequest {
        group_id,
        member_id,
        members,
    })
}

pub fn parse_consumer_group_heartbeat_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ConsumerGroupHeartbeatRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let member_epoch = reader.read_i32()?;
    let instance_id = {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    };
    let rack_id = {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    };
    let rebalance_timeout_ms = reader.read_i32()?;
    let sub_count = reader.read_flex_array_len(is_flexible)?;
    let mut subscribed_topic_names = Vec::new();
    for _ in 0..sub_count {
        subscribed_topic_names.push(reader.read_flex_string(is_flexible)?);
    }
    let server_assignor = {
        let s = reader.read_flex_nullable_string(is_flexible)?;
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    };
    let tp_count = reader.read_flex_array_len(is_flexible)?;
    let mut topic_partitions = Vec::new();
    for _ in 0..tp_count {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        topic_partitions.push(ConsumerGroupHeartbeatTopicPartition {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ConsumerGroupHeartbeatRequest {
        group_id,
        member_id,
        member_epoch,
        instance_id,
        rack_id,
        rebalance_timeout_ms,
        subscribed_topic_names,
        server_assignor,
        topic_partitions,
    })
}

pub fn parse_consumer_group_describe_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ConsumerGroupDescribeRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut group_ids = Vec::new();
    for _ in 0..count {
        group_ids.push(reader.read_flex_string(is_flexible)?);
    }
    let include_authorized_operations = reader.read_i8()? != 0;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ConsumerGroupDescribeRequest {
        group_ids,
        include_authorized_operations,
    })
}
