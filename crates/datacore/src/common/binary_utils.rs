// @generated from src/common/binary_utils.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn write_i16_be(buf: Vec<u8>, val: i16) {
    todo!()
}

pub fn write_i32_be(buf: Vec<u8>, val: i32) {
    todo!()
}

pub fn write_i64_be(buf: Vec<u8>, val: i64) {
    todo!()
}

pub fn read_i16_be(data: Vec<u8>) -> Result<i16, String> {
    todo!()
}

pub fn read_i32_be(data: Vec<u8>) -> Result<i32, String> {
    todo!()
}

pub fn read_i64_be(data: Vec<u8>) -> Result<i64, String> {
    todo!()
}

pub fn write_i32_le(buf: Vec<u8>, val: i32) {
    todo!()
}

pub fn write_i64_le(buf: Vec<u8>, val: i64) {
    todo!()
}

pub fn read_i32_le(data: Vec<u8>) -> i32 {
    todo!()
}

pub fn read_i64_le(data: Vec<u8>) -> i64 {
    todo!()
}

pub fn encode_varint(value: i64) -> Vec<u8> {
    todo!()
}

pub fn encode_uvarint(value: u64) -> Vec<u8> {
    todo!()
}

pub fn decode_varint(data: Vec<u8>) -> (i64, isize) {
    todo!()
}

pub fn decode_uvarint(data: Vec<u8>) -> (u64, isize) {
    todo!()
}

pub fn varint_size(value: i64) -> isize {
    todo!()
}

pub fn uvarint_size(value: u64) -> isize {
    todo!()
}

pub fn escape_json_string(s: String) -> String {
    todo!()
}

pub fn hex_char_to_nibble(c: u8) -> isize {
    todo!()
}
