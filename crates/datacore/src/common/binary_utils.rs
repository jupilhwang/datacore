// Common binary utility functions shared across architecture layers.

pub fn write_i16_be(buf: &mut Vec<u8>, val: i16) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn write_i32_be(buf: &mut Vec<u8>, val: i32) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn write_i64_be(buf: &mut Vec<u8>, val: i64) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn read_i16_be(data: Vec<u8>) -> Result<i16, String> {
    if data.len() < 2 {
        return Err(format!(
            "insufficient data: need 2 bytes, have {}",
            data.len()
        ));
    }
    Ok(i16::from_be_bytes([data[0], data[1]]))
}

pub fn read_i32_be(data: Vec<u8>) -> Result<i32, String> {
    if data.len() < 4 {
        return Err(format!(
            "insufficient data: need 4 bytes, have {}",
            data.len()
        ));
    }
    Ok(i32::from_be_bytes([data[0], data[1], data[2], data[3]]))
}

pub fn read_i64_be(data: Vec<u8>) -> Result<i64, String> {
    if data.len() < 8 {
        return Err(format!(
            "insufficient data: need 8 bytes, have {}",
            data.len()
        ));
    }
    Ok(i64::from_be_bytes([
        data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
    ]))
}

pub fn write_i32_le(buf: &mut Vec<u8>, val: i32) {
    buf.extend_from_slice(&val.to_le_bytes());
}

pub fn write_i64_le(buf: &mut Vec<u8>, val: i64) {
    buf.extend_from_slice(&val.to_le_bytes());
}

pub fn read_i32_le(data: Vec<u8>) -> i32 {
    if data.len() < 4 {
        return 0;
    }
    i32::from_le_bytes([data[0], data[1], data[2], data[3]])
}

pub fn read_i64_le(data: Vec<u8>) -> i64 {
    if data.len() < 8 {
        return 0;
    }
    i64::from_le_bytes([
        data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
    ])
}

pub fn encode_varint(value: i64) -> Vec<u8> {
    let zigzag = ((value as u64) << 1) ^ ((value >> 63) as u64);
    encode_uvarint(zigzag)
}

pub fn encode_uvarint(value: u64) -> Vec<u8> {
    let mut result = Vec::with_capacity(10);
    let mut v = value;
    while v >= 0x80 {
        result.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    result.push(v as u8);
    result
}

pub fn decode_varint(data: Vec<u8>) -> (i64, isize) {
    let (uval, n) = decode_uvarint(data);
    if n <= 0 {
        return (0, n);
    }
    let val = ((uval >> 1) as i64) ^ -((uval & 1) as i64);
    (val, n)
}

pub fn decode_uvarint(data: Vec<u8>) -> (u64, isize) {
    let mut result = 0u64;
    let mut shift = 0u32;
    for (i, b) in data.iter().enumerate() {
        if i >= 10 {
            return (0, -1);
        }
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return (result, (i + 1) as isize);
        }
        shift += 7;
    }
    (0, 0)
}

pub fn varint_size(value: i64) -> isize {
    let zigzag = ((value as u64) << 1) ^ ((value >> 63) as u64);
    uvarint_size(zigzag)
}

pub fn uvarint_size(value: u64) -> isize {
    let mut size = 1;
    let mut v = value;
    while v >= 0x80 {
        size += 1;
        v >>= 7;
    }
    size
}

pub fn escape_json_string(s: String) -> String {
    let mut result = String::with_capacity(s.len() + 10);
    for c in s.chars() {
        match c {
            '"' => result.push_str("\\\""),
            '\\' => result.push_str("\\\\"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            _ => result.push(c),
        }
    }
    result
}

pub fn hex_char_to_nibble(c: u8) -> isize {
    if c.is_ascii_digit() {
        (c - b'0') as isize
    } else if (b'a'..=b'f').contains(&c) {
        (c - b'a' + 10) as isize
    } else if (b'A'..=b'F').contains(&c) {
        (c - b'A' + 10) as isize
    } else {
        -1
    }
}
