// DataCore Rust implementation.

pub fn parse_share_group_heartbeat_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::ShareGroupHeartbeatRequest, String> {
    todo!()
}

pub fn parse_share_fetch_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::ShareFetchRequest, String> {
    todo!()
}

pub fn parse_share_acknowledge_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<crate::infra::protocol::kafka::ShareAcknowledgeRequest, String> {
    todo!()
}
