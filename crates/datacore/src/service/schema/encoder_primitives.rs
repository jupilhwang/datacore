// Primitive binary encoders for schema formats.

pub fn encode_varint_zigzag(val: i64) -> Vec<u8> {
    encode_varint(((val << 1) ^ (val >> 63)) as u64)
}

pub fn encode_varint(mut val: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        if val < 0x80 {
            out.push(val as u8);
            break;
        }
        out.push(((val & 0x7f) as u8) | 0x80);
        val >>= 7;
    }
    out
}

pub fn encode_float(val: f32) -> Vec<u8> {
    val.to_le_bytes().to_vec()
}
pub fn encode_double(val: f64) -> Vec<u8> {
    val.to_le_bytes().to_vec()
}

pub fn encode_bytes(data: Vec<u8>) -> Vec<u8> {
    let mut out = encode_varint_zigzag(data.len() as i64);
    out.extend_from_slice(&data);
    out
}

pub fn encode_string(s: String) -> Vec<u8> {
    encode_bytes(s.into_bytes())
}
