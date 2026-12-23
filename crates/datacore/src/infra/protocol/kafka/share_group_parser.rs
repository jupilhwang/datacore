// Share group protocol request parsers.

use crate::infra::protocol::kafka::{
    BinaryReader, ShareAcknowledgePartition, ShareAcknowledgeRequest, ShareAcknowledgeTopic,
    ShareAcknowledgementBatch, ShareFetchPartition, ShareFetchRequest, ShareFetchTopic,
    ShareForgottenTopic, ShareGroupHeartbeatRequest,
};

fn parse_batches(
    reader: &mut BinaryReader,
    flexible: bool,
) -> Result<Vec<ShareAcknowledgementBatch>, String> {
    let count = reader.read_flex_array_len(flexible)?;
    let mut out = Vec::new();
    for _ in 0..count {
        let first_offset = reader.read_i64()?;
        let last_offset = reader.read_i64()?;
        let tcount = reader.read_flex_array_len(flexible)?;
        let mut acknowledge_types = Vec::new();
        for _ in 0..tcount {
            acknowledge_types.push(reader.read_i8()? as u8);
        }
        out.push(ShareAcknowledgementBatch {
            first_offset,
            last_offset,
            acknowledge_types,
        });
    }
    Ok(out)
}

pub fn parse_share_group_heartbeat_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ShareGroupHeartbeatRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let member_epoch = reader.read_i32()?;
    let rack_id = reader.read_flex_string(is_flexible)?;
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut subscribed_topic_names = Vec::new();
    for _ in 0..count {
        subscribed_topic_names.push(reader.read_flex_string(is_flexible)?);
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ShareGroupHeartbeatRequest {
        group_id,
        member_id,
        member_epoch,
        rack_id,
        subscribed_topic_names,
    })
}

pub fn parse_share_fetch_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ShareFetchRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let share_session_epoch = reader.read_i32()?;
    let max_wait_ms = reader.read_i32()?;
    let min_bytes = reader.read_i32()?;
    let max_bytes = reader.read_i32()?;
    let max_records = reader.read_i32()?;
    let batch_size = reader.read_i32()?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let batches = parse_batches(&mut reader, is_flexible)?;
            partitions.push(ShareFetchPartition {
                partition_index,
                acknowledgement_batches: batches,
            });
        }
        topics.push(ShareFetchTopic {
            topic_id,
            partitions,
        });
    }
    let fcount = reader.read_flex_array_len(is_flexible)?;
    let mut forgotten_topics = Vec::new();
    for _ in 0..fcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        forgotten_topics.push(ShareForgottenTopic {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ShareFetchRequest {
        group_id,
        member_id,
        share_session_epoch,
        max_wait_ms,
        min_bytes,
        max_bytes,
        max_records,
        batch_size,
        topics,
        forgotten_topics,
    })
}

pub fn parse_share_acknowledge_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ShareAcknowledgeRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let member_id = reader.read_flex_string(is_flexible)?;
    let share_session_epoch = reader.read_i32()?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let batches = parse_batches(&mut reader, is_flexible)?;
            partitions.push(ShareAcknowledgePartition {
                partition_index,
                acknowledgement_batches: batches,
            });
        }
        topics.push(ShareAcknowledgeTopic {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ShareAcknowledgeRequest {
        group_id,
        member_id,
        share_session_epoch,
        topics,
    })
}
