// @generated from src/infra/protocol/kafka/share_group_state_parser.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn parse_initialize_share_group_state_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::InitializeShareGroupStateRequest, String> {
    todo!()
}

pub fn parse_read_share_group_state_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::ReadShareGroupStateRequest, String> {
    todo!()
}

pub fn parse_write_share_group_state_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::WriteShareGroupStateRequest, String> {
    todo!()
}

pub fn parse_delete_share_group_state_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::DeleteShareGroupStateRequest, String> {
    todo!()
}
