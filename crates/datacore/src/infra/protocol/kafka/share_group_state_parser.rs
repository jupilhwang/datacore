// Share group state protocol request parsers.

use crate::infra::protocol::kafka::{
    BinaryReader, DeleteShareGroupStateRequest, DeleteShareGroupStateTopicData,
    InitializeShareGroupStatePartitionData, InitializeShareGroupStateRequest,
    InitializeShareGroupStateTopicData, ReadShareGroupStatePartitionData,
    ReadShareGroupStateRequest, ReadShareGroupStateTopicData, StateBatch,
    WriteShareGroupStatePartitionData, WriteShareGroupStateRequest, WriteShareGroupStateTopicData,
};

fn parse_batches(reader: &mut BinaryReader, flexible: bool) -> Result<Vec<StateBatch>, String> {
    let count = reader.read_flex_array_len(flexible)?;
    let mut out = Vec::new();
    for _ in 0..count {
        let first_offset = reader.read_i64()?;
        let last_offset = reader.read_i64()?;
        let delivery_state = reader.read_i8()?;
        let delivery_count = reader.read_i16()?;
        out.push(StateBatch {
            first_offset,
            last_offset,
            delivery_state,
            delivery_count,
        });
    }
    Ok(out)
}

pub fn parse_initialize_share_group_state_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<InitializeShareGroupStateRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition = reader.read_i32()?;
            let state_epoch = reader.read_i32()?;
            let start_offset = reader.read_i64()?;
            partitions.push(InitializeShareGroupStatePartitionData {
                partition,
                state_epoch,
                start_offset,
            });
        }
        topics.push(InitializeShareGroupStateTopicData {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(InitializeShareGroupStateRequest { group_id, topics })
}

pub fn parse_read_share_group_state_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<ReadShareGroupStateRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition = reader.read_i32()?;
            let leader_epoch = reader.read_i32()?;
            partitions.push(ReadShareGroupStatePartitionData {
                partition,
                leader_epoch,
            });
        }
        topics.push(ReadShareGroupStateTopicData {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ReadShareGroupStateRequest { group_id, topics })
}

pub fn parse_write_share_group_state_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<WriteShareGroupStateRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition = reader.read_i32()?;
            let state_epoch = reader.read_i32()?;
            let leader_epoch = reader.read_i32()?;
            let start_offset = reader.read_i64()?;
            let delivery_complete_count = reader.read_i32()?;
            let state_batches = parse_batches(&mut reader, is_flexible)?;
            partitions.push(WriteShareGroupStatePartitionData {
                partition,
                state_epoch,
                leader_epoch,
                start_offset,
                delivery_complete_count,
                state_batches,
            });
        }
        topics.push(WriteShareGroupStateTopicData {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(WriteShareGroupStateRequest { group_id, topics })
}

pub fn parse_delete_share_group_state_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DeleteShareGroupStateRequest, String> {
    let group_id = reader.read_flex_string(is_flexible)?;
    let tcount = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..tcount {
        let topic_id = reader.read_uuid()?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        topics.push(DeleteShareGroupStateTopicData {
            topic_id,
            partitions,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DeleteShareGroupStateRequest { group_id, topics })
}
