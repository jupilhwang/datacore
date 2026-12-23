// @generated from src/infra/encoding/thrift_reader.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ThriftReader {
    pub fn read_varint32(&mut self) -> Result<u32, String> {
        todo!()
    }
    pub fn read_varint64(&mut self) -> Result<u64, String> {
        todo!()
    }
    pub fn skip_raw_bytes(&mut self, n: isize) -> Result<(), String> {
        todo!()
    }
    pub fn read_struct_begin(&mut self) {
        todo!()
    }
    pub fn read_struct_end(&mut self) -> Result<(), String> {
        todo!()
    }
    pub fn read_field_header(&mut self) -> Result<(u8, i16), String> {
        todo!()
    }
    pub fn read_i32(&mut self) -> Result<i32, String> {
        todo!()
    }
    pub fn read_i64(&mut self) -> Result<i64, String> {
        todo!()
    }
    pub fn read_string(&mut self) -> Result<String, String> {
        todo!()
    }
    pub fn read_binary(&mut self) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn read_list_begin(&mut self) -> Result<(u8, isize), String> {
        todo!()
    }
    pub fn read_raw_i32(&mut self) -> Result<i32, String> {
        todo!()
    }
    pub fn read_raw_i64(&mut self) -> Result<i64, String> {
        todo!()
    }
}

pub struct ThriftReader {
    pub buf: Vec<u8>,
    pub pos: isize,
}

pub fn new_thrift_reader(data: Vec<u8>) -> ThriftReader {
    todo!()
}

pub fn unzigzag32(n: u32) -> i32 {
    todo!()
}

pub fn unzigzag64(n: u64) -> i64 {
    todo!()
}
