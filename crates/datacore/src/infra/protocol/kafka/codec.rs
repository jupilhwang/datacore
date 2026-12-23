// Kafka binary protocol codec primitives and record batch parsing/encoding.

impl ByteView {
    pub fn slice(&self, start: isize, end: isize) -> Result<ByteView, String> {
        if start < 0 || end < start || end > self.length {
            return Err("byte view slice out of bounds".to_string());
        }
        Ok(ByteView {
            data: self.data.clone(),
            offset: self.offset + start,
            length: end - start,
        })
    }
    pub fn bytes(&self) -> Vec<u8> {
        let start = self.offset.max(0) as usize;
        let end = (self.offset + self.length).max(0) as usize;
        if start >= self.data.len() {
            return Vec::new();
        }
        self.data[start..end.min(self.data.len())].to_vec()
    }
    pub fn to_owned(&self) -> Vec<u8> {
        self.bytes()
    }
    pub fn to_string(&self) -> String {
        String::from_utf8_lossy(&self.bytes()).to_string()
    }
    pub fn len(&self) -> isize {
        self.length
    }
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }
}

fn eof() -> String {
    "unexpected end of buffer".to_string()
}

impl BinaryReader {
    pub fn remaining(&self) -> isize {
        (self.data.len() as isize - self.pos).max(0)
    }
    pub fn position(&self) -> isize {
        self.pos
    }
    fn take(&mut self, n: usize) -> Result<Vec<u8>, String> {
        if self.pos < 0 || self.pos as usize + n > self.data.len() {
            return Err(eof());
        }
        let start = self.pos as usize;
        self.pos += n as isize;
        Ok(self.data[start..start + n].to_vec())
    }
    pub fn read_i8(&mut self) -> Result<i8, String> {
        Ok(self.take(1)?[0] as i8)
    }
    pub fn read_i16(&mut self) -> Result<i16, String> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }
    pub fn read_i32(&mut self) -> Result<i32, String> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub fn read_i64(&mut self) -> Result<i64, String> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub fn read_uvarint(&mut self) -> Result<u64, String> {
        let mut result: u64 = 0;
        let mut shift = 0u32;
        for _ in 0..10 {
            let b = self.read_i8()? as u8;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        Err("varint too long".to_string())
    }
    pub fn read_varint(&mut self) -> Result<i64, String> {
        let u = self.read_uvarint()?;
        Ok(((u >> 1) as i64) ^ (-((u & 1) as i64)))
    }
    pub fn read_string(&mut self) -> Result<String, String> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(String::new());
        }
        let b = self.take(len as usize)?;
        Ok(String::from_utf8_lossy(&b).to_string())
    }
    pub fn read_nullable_string(&mut self) -> Result<String, String> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(String::new());
        }
        let b = self.take(len as usize)?;
        Ok(String::from_utf8_lossy(&b).to_string())
    }
    pub fn read_compact_string(&mut self) -> Result<String, String> {
        let n = self.read_uvarint()?;
        if n == 0 {
            return Ok(String::new());
        }
        let b = self.take((n - 1) as usize)?;
        Ok(String::from_utf8_lossy(&b).to_string())
    }
    pub fn read_compact_nullable_string(&mut self) -> Result<String, String> {
        self.read_compact_string()
    }
    pub fn read_bytes_len(&mut self, len: isize) -> Result<Vec<u8>, String> {
        if len < 0 {
            return Ok(Vec::new());
        }
        self.take(len as usize)
    }
    pub fn read_bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(Vec::new());
        }
        self.take(len as usize)
    }
    pub fn read_uuid(&mut self) -> Result<Vec<u8>, String> {
        self.take(16)
    }
    pub fn read_compact_bytes(&mut self) -> Result<Vec<u8>, String> {
        let n = self.read_uvarint()?;
        if n == 0 {
            return Ok(Vec::new());
        }
        self.take((n - 1) as usize)
    }
    pub fn read_array_len(&mut self) -> Result<isize, String> {
        let len = self.read_i32()?;
        Ok(if len < 0 { 0 } else { len as isize })
    }
    pub fn read_compact_array_len(&mut self) -> Result<isize, String> {
        let n = self.read_uvarint()?;
        Ok(if n == 0 { 0 } else { (n - 1) as isize })
    }
    pub fn skip(&mut self, n: isize) -> Result<(), String> {
        if n < 0 || self.pos + n > self.data.len() as isize {
            return Err(eof());
        }
        self.pos += n;
        Ok(())
    }
    pub fn read_bytes_view(&mut self, len: isize) -> Result<ByteView, String> {
        if len < 0 || self.pos + len > self.data.len() as isize {
            return Err(eof());
        }
        let view = ByteView {
            data: self.data.clone(),
            offset: self.pos,
            length: len,
        };
        self.pos += len;
        Ok(view)
    }
    pub fn read_bytes_as_view(&mut self) -> Result<ByteView, String> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(ByteView {
                data: self.data.clone(),
                offset: self.pos,
                length: 0,
            });
        }
        self.read_bytes_view(len as isize)
    }
    pub fn read_compact_bytes_view(&mut self) -> Result<ByteView, String> {
        let n = self.read_uvarint()?;
        if n == 0 {
            return Ok(ByteView {
                data: self.data.clone(),
                offset: self.pos,
                length: 0,
            });
        }
        self.read_bytes_view((n - 1) as isize)
    }
    pub fn peek_bytes_view(&self, len: isize) -> Result<ByteView, String> {
        if len < 0 || self.pos + len > self.data.len() as isize {
            return Err(eof());
        }
        Ok(ByteView {
            data: self.data.clone(),
            offset: self.pos,
            length: len,
        })
    }
    pub fn remaining_view(&self) -> ByteView {
        let len = self.remaining();
        ByteView {
            data: self.data.clone(),
            offset: self.pos.max(0),
            length: len,
        }
    }
    pub fn read_i32_bytes(&mut self) -> Result<Vec<u8>, String> {
        self.take(4)
    }
    pub fn skip_tagged_fields(&mut self) -> Result<(), String> {
        let count = self.read_uvarint()?;
        for _ in 0..count {
            let _tag = self.read_uvarint()?;
            let size = self.read_uvarint()?;
            self.skip(size as isize)?;
        }
        Ok(())
    }
    pub fn read_flex_string(&mut self, flexible: bool) -> Result<String, String> {
        if flexible {
            self.read_compact_string()
        } else {
            self.read_string()
        }
    }
    pub fn read_flex_nullable_string(&mut self, flexible: bool) -> Result<String, String> {
        if flexible {
            self.read_compact_nullable_string()
        } else {
            self.read_nullable_string()
        }
    }
    pub fn read_flex_bytes(&mut self, flexible: bool) -> Result<Vec<u8>, String> {
        if flexible {
            self.read_compact_bytes()
        } else {
            self.read_bytes()
        }
    }
    pub fn read_flex_array_len(&mut self, flexible: bool) -> Result<isize, String> {
        if flexible {
            self.read_compact_array_len()
        } else {
            self.read_array_len()
        }
    }
    pub fn skip_flex_tagged_fields(&mut self, flexible: bool) -> Result<(), String> {
        if flexible {
            self.skip_tagged_fields()
        } else {
            Ok(())
        }
    }
}

impl BinaryWriter {
    pub fn bytes(&self) -> Vec<u8> {
        self.data.clone()
    }
    pub fn len(&self) -> isize {
        self.data.len() as isize
    }
    pub fn write_i8(&mut self, val: i8) {
        self.data.push(val as u8);
    }
    pub fn write_i16(&mut self, val: i16) {
        self.data.extend_from_slice(&val.to_be_bytes());
    }
    pub fn write_i32(&mut self, val: i32) {
        self.data.extend_from_slice(&val.to_be_bytes());
    }
    pub fn write_u32(&mut self, val: u32) {
        self.data.extend_from_slice(&val.to_be_bytes());
    }
    pub fn write_i64(&mut self, val: i64) {
        self.data.extend_from_slice(&val.to_be_bytes());
    }
    pub fn write_uvarint(&mut self, mut val: u64) {
        loop {
            if val < 0x80 {
                self.data.push(val as u8);
                break;
            }
            self.data.push(((val & 0x7f) as u8) | 0x80);
            val >>= 7;
        }
    }
    pub fn write_varint(&mut self, val: i64) {
        let zz = ((val << 1) ^ (val >> 63)) as u64;
        self.write_uvarint(zz);
    }
    pub fn write_string(&mut self, s: String) {
        let b = s.as_bytes();
        self.write_i16(b.len() as i16);
        self.data.extend_from_slice(b);
    }
    pub fn write_nullable_string(&mut self, s: Option<String>) {
        match s {
            None => self.write_i16(-1),
            Some(v) => self.write_string(v),
        }
    }
    pub fn write_compact_string(&mut self, s: String) {
        let b = s.as_bytes();
        self.write_uvarint(b.len() as u64 + 1);
        self.data.extend_from_slice(b);
    }
    pub fn write_compact_nullable_string(&mut self, s: Option<String>) {
        match s {
            None => self.write_uvarint(0),
            Some(v) => self.write_compact_string(v),
        }
    }
    pub fn write_bytes(&mut self, b: Vec<u8>) {
        self.write_i32(b.len() as i32);
        self.data.extend_from_slice(&b);
    }
    pub fn write_compact_bytes(&mut self, b: Vec<u8>) {
        self.write_uvarint(b.len() as u64 + 1);
        self.data.extend_from_slice(&b);
    }
    pub fn write_uuid(&mut self, uuid: Vec<u8>) {
        let mut buf = [0u8; 16];
        let n = uuid.len().min(16);
        buf[..n].copy_from_slice(&uuid[..n]);
        self.data.extend_from_slice(&buf);
    }
    pub fn write_array_len(&mut self, len: isize) {
        self.write_i32(len as i32);
    }
    pub fn write_compact_array_len(&mut self, len: isize) {
        self.write_uvarint(if len < 0 { 0 } else { len as u64 + 1 });
    }
    pub fn write_tagged_fields(&mut self) {
        self.write_uvarint(0);
    }
    pub fn write_tagged_field_header(&mut self, tag: isize, size: isize) {
        self.write_uvarint(tag as u64);
        self.write_uvarint(size as u64);
    }
    pub fn write_raw(&mut self, b: Vec<u8>) {
        self.data.extend_from_slice(&b);
    }
}

pub struct ByteView {
    pub data: Vec<u8>,
    pub offset: isize,
    pub length: isize,
}

pub struct BinaryReader {
    pub data: Vec<u8>,
    pub pos: isize,
}

pub fn new_reader(data: Vec<u8>) -> BinaryReader {
    BinaryReader { data, pos: 0 }
}

pub struct BinaryWriter {
    pub data: Vec<u8>,
}

pub fn new_writer() -> BinaryWriter {
    BinaryWriter { data: Vec::new() }
}

pub fn new_writer_with_capacity(capacity: isize) -> BinaryWriter {
    BinaryWriter {
        data: Vec::with_capacity(capacity.max(0) as usize),
    }
}

pub struct ParsedRecordBatch {
    pub base_offset: i64,
    pub partition_leader_epoch: i32,
    pub magic: i8,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub first_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: Vec<crate::domain::Record>,
}

pub fn parse_record_batch(data: Vec<u8>) -> Result<ParsedRecordBatch, String> {
    if data.len() < 61 {
        return Err("record batch too short".to_string());
    }
    let mut r = new_reader(data);
    let base_offset = r.read_i64()?;
    let batch_length = r.read_i32()?;
    let _ = batch_length;
    let partition_leader_epoch = r.read_i32()?;
    let magic = r.read_i8()?;
    let crc = r.read_i32()? as u32;
    let crc_start = r.position() as usize;
    let attributes = r.read_i16()?;
    let last_offset_delta = r.read_i32()?;
    let first_timestamp = r.read_i64()?;
    let max_timestamp = r.read_i64()?;
    let producer_id = r.read_i64()?;
    let producer_epoch = r.read_i16()?;
    let base_sequence = r.read_i32()?;
    let records_count = r.read_i32()?;
    if magic != 2 {
        return Err(format!("unsupported record batch magic {}", magic));
    }
    let computed_crc = crc32c_checksum(r.data[crc_start..].to_vec());
    if computed_crc != crc {
        return Err("record batch CRC mismatch".to_string());
    }
    let compression = (attributes & 0x7) as u8;
    let mut records = Vec::new();
    for _ in 0..records_count.max(0) {
        let rec = parse_record_from_reader(&mut r, base_offset, first_timestamp, compression)?;
        records.push(rec);
    }
    Ok(ParsedRecordBatch {
        base_offset,
        partition_leader_epoch,
        magic,
        attributes,
        last_offset_delta,
        first_timestamp,
        max_timestamp,
        producer_id,
        producer_epoch,
        base_sequence,
        records,
    })
}

fn parse_record_from_reader(
    r: &mut BinaryReader,
    base_offset: i64,
    base_timestamp: i64,
    compression: u8,
) -> Result<crate::domain::Record, String> {
    let length = r.read_varint()?;
    if length < 0 {
        return Err("negative record length".to_string());
    }
    let end = r.position() + length as isize;
    let _attributes = r.read_i8()?;
    let timestamp_delta = r.read_varint()?;
    let offset_delta = r.read_varint()?;
    let key_len = r.read_varint()?;
    let key = if key_len < 0 {
        Vec::new()
    } else {
        r.read_bytes_len(key_len as isize)?
    };
    let value_len = r.read_varint()?;
    let value = if value_len < 0 {
        Vec::new()
    } else {
        r.read_bytes_len(value_len as isize)?
    };
    let header_count = r.read_varint()?.max(0);
    let mut headers = std::collections::HashMap::new();
    for _ in 0..header_count {
        let hk_len = r.read_varint()?;
        let hk = if hk_len < 0 {
            String::new()
        } else {
            String::from_utf8_lossy(&r.read_bytes_len(hk_len as isize)?).to_string()
        };
        let hv_len = r.read_varint()?;
        let hv = if hv_len < 0 {
            Vec::new()
        } else {
            r.read_bytes_len(hv_len as isize)?
        };
        headers.insert(hk, hv);
    }
    if r.position() < end {
        r.skip(end - r.position())?;
    }
    let _ = offset_delta;
    Ok(crate::domain::Record {
        key,
        value,
        headers,
        timestamp: base_timestamp + timestamp_delta,
        compression_type: compression,
        is_control_record: false,
        control_type: crate::domain::ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    })
}

pub fn parse_nested_record_batch(data: Vec<u8>) -> Result<ParsedRecordBatch, String> {
    parse_record_batch(data)
}

pub fn parse_message_set(data: Vec<u8>) -> Result<ParsedRecordBatch, String> {
    if data.len() >= 17 && data[16] == 2 {
        return parse_record_batch(data);
    }
    // Legacy message set: offset i64, message_size i32, crc i32, magic i8, attributes i8, ...
    let mut r = new_reader(data);
    let mut base_offset = 0i64;
    let mut records = Vec::new();
    let mut first_timestamp = 0i64;
    let mut max_timestamp = 0i64;
    let mut count = 0i32;
    while r.remaining() > 12 {
        let offset = r.read_i64()?;
        let size = r.read_i32()?;
        if size < 0 || r.remaining() < size as isize {
            break;
        }
        if count == 0 {
            base_offset = offset;
        }
        let _crc = r.read_i32()?;
        let magic = r.read_i8()?;
        let _attrs = r.read_i8()?;
        let timestamp = if magic >= 1 { r.read_i64()? } else { 0 };
        let key = r.read_bytes()?;
        let value = r.read_bytes()?;
        if count == 0 {
            first_timestamp = timestamp;
        }
        max_timestamp = max_timestamp.max(timestamp);
        records.push(crate::domain::Record {
            key,
            value,
            headers: std::collections::HashMap::new(),
            timestamp,
            compression_type: 0,
            is_control_record: false,
            control_type: crate::domain::ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        });
        count += 1;
    }
    Ok(ParsedRecordBatch {
        base_offset,
        partition_leader_epoch: -1,
        magic: 2,
        attributes: 0,
        last_offset_delta: count.saturating_sub(1),
        first_timestamp,
        max_timestamp,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        records,
    })
}

pub fn parse_record(
    reader: BinaryReader,
    base_timestamp: i64,
) -> Result<crate::domain::Record, String> {
    let mut r = new_reader(reader.data);
    r.pos = reader.pos;
    parse_record_from_reader(&mut r, 0, base_timestamp, 0)
}

pub fn crc32c_checksum(data: Vec<u8>) -> u32 {
    crate::common::crc32c::crc32c(data)
}

fn encode_record_bytes(
    rec: &crate::domain::Record,
    offset_delta: isize,
    base_timestamp: i64,
) -> Vec<u8> {
    let mut body = new_writer();
    body.write_i8(0);
    body.write_varint(rec.timestamp - base_timestamp);
    body.write_varint(offset_delta as i64);
    if rec.key.is_empty() {
        body.write_varint(-1);
    } else {
        body.write_varint(rec.key.len() as i64);
        body.write_raw(rec.key.clone());
    }
    if rec.value.is_empty() {
        body.write_varint(-1);
    } else {
        body.write_varint(rec.value.len() as i64);
        body.write_raw(rec.value.clone());
    }
    body.write_varint(rec.headers.len() as i64);
    for (k, v) in &rec.headers {
        body.write_varint(k.len() as i64);
        body.write_raw(k.as_bytes().to_vec());
        body.write_varint(v.len() as i64);
        body.write_raw(v.clone());
    }
    let mut w = new_writer();
    w.write_varint(body.data.len() as i64);
    w.write_raw(body.data);
    w.bytes()
}

pub fn encode_record_batch(records: Vec<crate::domain::Record>, base_offset: i64) -> Vec<u8> {
    let base_timestamp = records.first().map(|r| r.timestamp).unwrap_or(0);
    let max_timestamp = records
        .iter()
        .map(|r| r.timestamp)
        .max()
        .unwrap_or(base_timestamp);
    let producer_id = records
        .iter()
        .map(|r| r.producer_id)
        .find(|id| *id >= 0)
        .unwrap_or(-1);
    let producer_epoch = records
        .iter()
        .map(|r| r.producer_epoch)
        .find(|e| *e >= 0)
        .unwrap_or(-1);
    let mut rec_buf = Vec::new();
    for (i, rec) in records.iter().enumerate() {
        rec_buf.extend_from_slice(&encode_record_bytes(rec, i as isize, base_timestamp));
    }
    let batch_length = 49 + rec_buf.len() as i32;
    let mut w = new_writer();
    w.write_i64(base_offset);
    w.write_i32(batch_length);
    w.write_i32(-1);
    w.write_i8(2);
    let crc_pos = w.data.len();
    w.write_i32(0);
    let crc_start = w.data.len();
    w.write_i16(0);
    w.write_i32(records.len().saturating_sub(1) as i32);
    w.write_i64(base_timestamp);
    w.write_i64(max_timestamp);
    w.write_i64(producer_id);
    w.write_i16(producer_epoch);
    w.write_i32(-1);
    w.write_i32(records.len() as i32);
    w.write_raw(rec_buf);
    let crc = crc32c_checksum(w.data[crc_start..].to_vec());
    w.data[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_be_bytes());
    w.bytes()
}

pub fn encode_record(
    mut writer: BinaryWriter,
    record: crate::domain::Record,
    offset_delta: isize,
    base_timestamp: i64,
) {
    writer.write_raw(encode_record_bytes(&record, offset_delta, base_timestamp));
}
