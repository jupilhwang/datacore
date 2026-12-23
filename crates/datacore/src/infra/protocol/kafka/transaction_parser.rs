// @generated from src/infra/protocol/kafka/transaction_parser.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn parse_init_producer_id_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::InitProducerIdRequest, String> {
    todo!()
}

pub fn parse_add_partitions_to_txn_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::AddPartitionsToTxnRequest, String> {
    todo!()
}

pub fn parse_add_offsets_to_txn_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::AddOffsetsToTxnRequest, String> {
    todo!()
}

pub fn parse_end_txn_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::EndTxnRequest, String> {
    todo!()
}

pub fn parse_write_txn_markers_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::WriteTxnMarkersRequest, String> {
    todo!()
}

pub fn parse_txn_offset_commit_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::TxnOffsetCommitRequest, String> {
    todo!()
}
