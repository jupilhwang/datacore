// Thrift compact protocol writer.

impl ThriftWriter {
    pub fn bytes(&self) -> Vec<u8> {
        self.buf.clone()
    }
    pub fn write_varint32(&mut self, mut n: u32) {
        loop {
            if n < 0x80 {
                self.buf.push(n as u8);
                break;
            }
            self.buf.push(((n & 0x7f) as u8) | 0x80);
            n >>= 7;
        }
    }
    pub fn write_varint64(&mut self, mut n: u64) {
        loop {
            if n < 0x80 {
                self.buf.push(n as u8);
                break;
            }
            self.buf.push(((n & 0x7f) as u8) | 0x80);
            n >>= 7;
        }
    }
    pub fn write_struct_begin(&mut self) {
        self.field_stack.push(self.last_field_id);
        self.last_field_id = 0;
    }
    pub fn write_struct_end(&mut self) {
        self.buf.push(0);
        self.last_field_id = self.field_stack.pop().unwrap_or(0);
    }
    pub fn write_field_header(&mut self, field_type: u8, field_id: i16) {
        let delta = field_id - self.last_field_id;
        if delta > 0 && delta <= 15 {
            self.buf.push(((delta as u8) << 4) | (field_type & 0x0f));
        } else {
            self.buf.push(field_type & 0x0f);
            self.write_varint32(zigzag32(field_id as i32));
        }
        self.last_field_id = field_id;
    }
    pub fn write_bool(&mut self, field_id: i16, val: bool) {
        self.write_field_header(if val { 1 } else { 2 }, field_id);
    }
    pub fn write_i8(&mut self, field_id: i16, val: i8) {
        self.write_field_header(3, field_id);
        self.buf.push(val as u8);
    }
    pub fn write_i16(&mut self, field_id: i16, val: i16) {
        self.write_field_header(4, field_id);
        self.write_varint32(zigzag32(val as i32));
    }
    pub fn write_i32(&mut self, field_id: i16, val: i32) {
        self.write_field_header(5, field_id);
        self.write_varint32(zigzag32(val));
    }
    pub fn write_i64(&mut self, field_id: i16, val: i64) {
        self.write_field_header(6, field_id);
        self.write_varint64(zigzag64(val));
    }
    pub fn write_binary(&mut self, field_id: i16, data: Vec<u8>) {
        self.write_field_header(8, field_id);
        self.write_raw_binary(data);
    }
    pub fn write_string(&mut self, field_id: i16, val: String) {
        self.write_field_header(8, field_id);
        self.write_raw_string(val);
    }
    pub fn write_raw_binary(&mut self, data: Vec<u8>) {
        self.write_varint32(data.len() as u32);
        self.buf.extend_from_slice(&data);
    }
    pub fn write_raw_string(&mut self, val: String) {
        self.write_raw_binary(val.into_bytes());
    }
    pub fn write_list_begin(&mut self, field_id: i16, elem_type: u8, count: isize) {
        self.write_field_header(9, field_id);
        if count < 15 {
            self.buf
                .push(((count.max(0) as u8) << 4) | (elem_type & 0x0f));
        } else {
            self.buf.push(0xf0 | (elem_type & 0x0f));
            self.write_varint32(count as u32);
        }
    }
    pub fn write_raw_i32(&mut self, val: i32) {
        self.write_varint32(zigzag32(val));
    }
    pub fn write_raw_i64(&mut self, val: i64) {
        self.write_varint64(zigzag64(val));
    }
    pub fn write_raw_struct_begin(&mut self) {
        self.field_stack.push(self.last_field_id);
        self.last_field_id = 0;
    }
    pub fn write_raw_struct_end(&mut self) {
        self.buf.push(0);
        self.last_field_id = self.field_stack.pop().unwrap_or(0);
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
    ThriftWriter {
        buf: Vec::new(),
        last_field_id: 0,
        field_stack: Vec::new(),
    }
}

pub fn zigzag32(n: i32) -> u32 {
    ((n << 1) ^ (n >> 31)) as u32
}

pub fn zigzag64(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}
