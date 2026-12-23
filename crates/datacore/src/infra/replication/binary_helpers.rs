// @generated from src/infra/replication/binary_helpers.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn write_i16(buf: Vec<u8>, val: i16) {
    todo!()
}

pub fn write_i32(buf: Vec<u8>, val: i32) {
    todo!()
}

pub fn write_i64(buf: Vec<u8>, val: i64) {
    todo!()
}

pub fn write_string(buf: Vec<u8>, s: String) -> Result<(), String> {
    todo!()
}

pub fn write_bytes(buf: Vec<u8>, data: Vec<u8>) {
    todo!()
}

pub fn read_i16(data: Vec<u8>, offset: isize) -> Result<i16, String> {
    todo!()
}

pub fn read_i32(data: Vec<u8>, offset: isize) -> Result<i32, String> {
    todo!()
}

pub fn read_i64(data: Vec<u8>, offset: isize) -> Result<i64, String> {
    todo!()
}

pub fn read_string(data: Vec<u8>, offset: isize) -> Result<(String, isize), String> {
    todo!()
}

pub fn read_bytes(data: Vec<u8>, offset: isize) -> Result<(Vec<u8>, isize), String> {
    todo!()
}

pub fn decode_fields(
    data: Vec<u8>,
    start_pos: isize,
) -> Result<crate::domain::ReplicationMessage, String> {
    todo!()
}

pub fn decode_msg_type(b: u8) -> Result<crate::domain::ReplicationType, String> {
    todo!()
}

pub fn read_exact(conn: std::net::TcpStream, buf: Vec<u8>) -> Result<(), String> {
    todo!()
}
