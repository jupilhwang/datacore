// Thrift compact protocol reader.

impl ThriftReader {
    pub fn read_varint32(&mut self) -> Result<u32, String> {
        let v = self.read_varint64()?;
        Ok(v as u32)
    }
    pub fn read_varint64(&mut self) -> Result<u64, String> {
        let mut result: u64 = 0;
        let mut shift = 0u32;
        loop {
            if self.pos < 0 || self.pos as usize >= self.buf.len() {
                return Err("thrift unexpected EOF".to_string());
            }
            let b = self.buf[self.pos as usize];
            self.pos += 1;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 64 {
                return Err("thrift varint too long".to_string());
            }
        }
    }
    pub fn skip_raw_bytes(&mut self, n: isize) -> Result<(), String> {
        if n < 0 || self.pos + n > self.buf.len() as isize {
            return Err("thrift skip out of bounds".to_string());
        }
        self.pos += n;
        Ok(())
    }
    pub fn read_struct_begin(&mut self) {
        self.field_stack.push(self.last_field_id);
        self.last_field_id = 0;
    }
    pub fn read_struct_end(&mut self) -> Result<(), String> {
        self.last_field_id = self.field_stack.pop().unwrap_or(0);
        Ok(())
    }
    pub fn read_field_header(&mut self) -> Result<(u8, i16), String> {
        if self.pos < 0 || self.pos as usize >= self.buf.len() {
            return Err("thrift unexpected EOF".to_string());
        }
        let b = self.buf[self.pos as usize];
        self.pos += 1;
        if b == 0 {
            return Ok((0, 0));
        }
        let field_type = b & 0x0f;
        let delta = ((b >> 4) & 0x0f) as i16;
        let field_id = if delta == 0 {
            unzigzag32(self.read_varint32()?) as i16
        } else {
            self.last_field_id + delta
        };
        self.last_field_id = field_id;
        Ok((field_type, field_id))
    }
    pub fn read_i32(&mut self) -> Result<i32, String> {
        Ok(unzigzag32(self.read_varint32()?))
    }
    pub fn read_i64(&mut self) -> Result<i64, String> {
        Ok(unzigzag64(self.read_varint64()?))
    }
    pub fn read_string(&mut self) -> Result<String, String> {
        let b = self.read_binary()?;
        Ok(String::from_utf8_lossy(&b).to_string())
    }
    pub fn read_binary(&mut self) -> Result<Vec<u8>, String> {
        let len = self.read_varint32()? as usize;
        if self.pos < 0 || self.pos as usize + len > self.buf.len() {
            return Err("thrift binary out of bounds".to_string());
        }
        let start = self.pos as usize;
        self.pos += len as isize;
        Ok(self.buf[start..start + len].to_vec())
    }
    pub fn read_list_begin(&mut self) -> Result<(u8, isize), String> {
        if self.pos < 0 || self.pos as usize >= self.buf.len() {
            return Err("thrift unexpected EOF".to_string());
        }
        let b = self.buf[self.pos as usize];
        self.pos += 1;
        let elem_type = b & 0x0f;
        let size = ((b >> 4) & 0x0f) as isize;
        let size = if size == 15 {
            self.read_varint32()? as isize
        } else {
            size
        };
        Ok((elem_type, size))
    }
    pub fn read_raw_i32(&mut self) -> Result<i32, String> {
        Ok(unzigzag32(self.read_varint32()?))
    }
    pub fn read_raw_i64(&mut self) -> Result<i64, String> {
        Ok(unzigzag64(self.read_varint64()?))
    }
}

pub struct ThriftReader {
    pub buf: Vec<u8>,
    pub pos: isize,
    pub last_field_id: i16,
    pub field_stack: Vec<i16>,
}

pub fn new_thrift_reader(data: Vec<u8>) -> ThriftReader {
    ThriftReader {
        buf: data,
        pos: 0,
        last_field_id: 0,
        field_stack: Vec::new(),
    }
}

pub fn unzigzag32(n: u32) -> i32 {
    ((n >> 1) as i32) ^ (-((n & 1) as i32))
}

pub fn unzigzag64(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}
