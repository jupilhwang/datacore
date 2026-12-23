// Transaction protocol request parsers.

use crate::infra::protocol::kafka::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, AddPartitionsToTxnTopic, BinaryReader,
    EndTxnRequest, InitProducerIdRequest, TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition,
    TxnOffsetCommitRequestTopic, WriteTxnMarker, WriteTxnMarkerTopic, WriteTxnMarkersRequest,
};

pub fn parse_init_producer_id_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<InitProducerIdRequest, String> {
    let tid = reader.read_flex_nullable_string(is_flexible)?;
    let transaction_timeout_ms = reader.read_i32()?;
    let producer_id = if version >= 3 { reader.read_i64()? } else { -1 };
    let producer_epoch = if version >= 3 { reader.read_i16()? } else { -1 };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(InitProducerIdRequest {
        transactional_id: if tid.is_empty() { None } else { Some(tid) },
        transaction_timeout_ms,
        producer_id,
        producer_epoch,
    })
}

pub fn parse_add_partitions_to_txn_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<AddPartitionsToTxnRequest, String> {
    let transactional_id = reader.read_flex_string(is_flexible)?;
    let producer_id = reader.read_i64()?;
    let producer_epoch = reader.read_i16()?;
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..count {
        let name = reader.read_flex_string(is_flexible)?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            partitions.push(reader.read_i32()?);
        }
        topics.push(AddPartitionsToTxnTopic { name, partitions });
    }
    let _ = version;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(AddPartitionsToTxnRequest {
        transactional_id,
        producer_id,
        producer_epoch,
        topics,
    })
}

pub fn parse_add_offsets_to_txn_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<AddOffsetsToTxnRequest, String> {
    let transactional_id = reader.read_flex_string(is_flexible)?;
    let producer_id = reader.read_i64()?;
    let producer_epoch = reader.read_i16()?;
    let group_id = reader.read_flex_string(is_flexible)?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(AddOffsetsToTxnRequest {
        transactional_id,
        producer_id,
        producer_epoch,
        group_id,
    })
}

pub fn parse_end_txn_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<EndTxnRequest, String> {
    let transactional_id = reader.read_flex_string(is_flexible)?;
    let producer_id = reader.read_i64()?;
    let producer_epoch = reader.read_i16()?;
    let transaction_result = reader.read_i8()? != 0;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(EndTxnRequest {
        transactional_id,
        producer_id,
        producer_epoch,
        transaction_result,
    })
}

pub fn parse_write_txn_markers_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<WriteTxnMarkersRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut markers = Vec::new();
    for _ in 0..count {
        let producer_id = reader.read_i64()?;
        let producer_epoch = reader.read_i16()?;
        let transaction_result = reader.read_i8()? != 0;
        let tcount = reader.read_flex_array_len(is_flexible)?;
        let mut topics = Vec::new();
        for _ in 0..tcount {
            let name = reader.read_flex_string(is_flexible)?;
            let pcount = reader.read_flex_array_len(is_flexible)?;
            let mut partition_indexes = Vec::new();
            for _ in 0..pcount {
                partition_indexes.push(reader.read_i32()?);
            }
            topics.push(WriteTxnMarkerTopic {
                name,
                partition_indexes,
            });
        }
        let coordinator_epoch = reader.read_i32()?;
        markers.push(WriteTxnMarker {
            producer_id,
            producer_epoch,
            transaction_result,
            topics,
            coordinator_epoch,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(WriteTxnMarkersRequest { markers })
}

pub fn parse_txn_offset_commit_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<TxnOffsetCommitRequest, String> {
    let transactional_id = reader.read_flex_string(is_flexible)?;
    let group_id = reader.read_flex_string(is_flexible)?;
    let producer_id = reader.read_i64()?;
    let producer_epoch = reader.read_i16()?;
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
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut topics = Vec::new();
    for _ in 0..count {
        let name = reader.read_flex_string(is_flexible)?;
        let pcount = reader.read_flex_array_len(is_flexible)?;
        let mut partitions = Vec::new();
        for _ in 0..pcount {
            let partition_index = reader.read_i32()?;
            let committed_offset = reader.read_i64()?;
            let committed_leader_epoch = if version >= 2 { reader.read_i32()? } else { -1 };
            let committed_metadata = reader.read_flex_nullable_string(is_flexible)?;
            partitions.push(TxnOffsetCommitRequestPartition {
                partition_index,
                committed_offset,
                committed_leader_epoch,
                committed_metadata,
            });
        }
        topics.push(TxnOffsetCommitRequestTopic { name, partitions });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(TxnOffsetCommitRequest {
        transactional_id,
        group_id,
        producer_id,
        producer_epoch,
        generation_id,
        member_id,
        group_instance_id,
        topics,
    })
}
