// @generated from src/infra/encoding/thrift_compact.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ThriftWriter {
    pub fn bytes(&self) -> Vec<u8> {
        todo!()
    }
    pub fn write_varint32(&mut self, n: u32) {
        todo!()
    }
    pub fn write_varint64(&mut self, n: u64) {
        todo!()
    }
    pub fn write_struct_begin(&mut self) {
        todo!()
    }
    pub fn write_struct_end(&mut self) {
        todo!()
    }
    pub fn write_field_header(&mut self, field_type: u8, field_id: i16) {
        todo!()
    }
    pub fn write_bool(&mut self, field_id: i16, val: bool) {
        todo!()
    }
    pub fn write_i8(&mut self, field_id: i16, val: i8) {
        todo!()
    }
    pub fn write_i16(&mut self, field_id: i16, val: i16) {
        todo!()
    }
    pub fn write_i32(&mut self, field_id: i16, val: i32) {
        todo!()
    }
    pub fn write_i64(&mut self, field_id: i16, val: i64) {
        todo!()
    }
    pub fn write_binary(&mut self, field_id: i16, data: Vec<u8>) {
        todo!()
    }
    pub fn write_string(&mut self, field_id: i16, val: String) {
        todo!()
    }
    pub fn write_raw_binary(&mut self, data: Vec<u8>) {
        todo!()
    }
    pub fn write_raw_string(&mut self, val: String) {
        todo!()
    }
    pub fn write_list_begin(&mut self, field_id: i16, elem_type: u8, count: isize) {
        todo!()
    }
    pub fn write_raw_i32(&mut self, val: i32) {
        todo!()
    }
    pub fn write_raw_i64(&mut self, val: i64) {
        todo!()
    }
    pub fn write_raw_struct_begin(&mut self) {
        todo!()
    }
    pub fn write_raw_struct_end(&mut self) {
        todo!()
    }
}

pub const thrift_type_boolean_true: i64 = 1;

pub const thrift_type_boolean_false: i64 = 2;

pub const thrift_type_byte: i64 = 3;

pub const thrift_type_i16: i64 = 4;

pub const thrift_type_i32: i64 = 5;

pub const thrift_type_i64: i64 = 6;

pub const thrift_type_double: i64 = 7;

pub const thrift_type_binary: i64 = 8;

pub const thrift_type_list: i64 = 9;

pub const thrift_type_set: i64 = 10;

pub const thrift_type_map: i64 = 11;

pub const thrift_type_struct: i64 = 12;

pub const thrift_stop: i64 = 0;

pub struct ThriftWriter {
    pub buf: Vec<u8>,
    pub last_field_id: i16,
    pub field_stack: Vec<i16>,
}

pub fn new_thrift_writer() -> ThriftWriter {
    todo!()
}

pub fn zigzag32(n: i32) -> u32 {
    todo!()
}

pub fn zigzag64(n: i64) -> u64 {
    todo!()
}
