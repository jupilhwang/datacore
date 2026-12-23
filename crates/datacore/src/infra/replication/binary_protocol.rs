// @generated from src/infra/replication/binary_protocol.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl BinaryProtocol {
    pub fn encode(&self, msg: crate::domain::ReplicationMessage) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn decode(&self, data: Vec<u8>) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn read_message(
        &self,
        conn: std::net::TcpStream,
        timeout_ms: i64,
    ) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn write_message(
        &self,
        conn: std::net::TcpStream,
        msg: crate::domain::ReplicationMessage,
    ) -> Result<(), String> {
        todo!()
    }
}

pub const binary_protocol_version: i64 = 1;

pub const binary_min_frame_size: i64 = 6;

pub const max_binary_payload_size: i64 = 10485760;

pub struct BinaryProtocol {}

pub fn calc_payload_size(msg: crate::domain::ReplicationMessage) -> isize {
    todo!()
}
