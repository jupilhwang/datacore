// Pure Rust Snappy implementation (raw snappy block format).

impl SnappyCompressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let mut result = Vec::with_capacity(data.len() + 10);
        write_varint(&mut result, data.len() as isize);
        let mut offset = 0usize;
        while offset < data.len() {
            let remaining = data.len() - offset;
            let lit_len = remaining.min(128);
            write_literal_tag(&mut result, lit_len);
            result.extend_from_slice(&data[offset..offset + lit_len]);
            offset += lit_len;
        }
        Ok(result)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let (uncompressed_len, bytes_read) = read_varint(data.clone(), 0)?;
        if uncompressed_len <= 0 {
            return Ok(Vec::new());
        }
        let pos = bytes_read as usize;
        if pos >= data.len() {
            return Err("invalid snappy data: incomplete".to_string());
        }
        let mut result = Vec::with_capacity(uncompressed_len as usize);
        let consumed = snappy_decompress_raw(data[pos..].to_vec(), &mut result)?;
        let _ = consumed;
        if result.len() != uncompressed_len as usize {
            return Err(format!(
                "snappy decompression size mismatch: expected {}, got {}",
                uncompressed_len,
                result.len()
            ));
        }
        Ok(result)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::snappy
    }
}

impl crate::infra::compression::Compressor for SnappyCompressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        SnappyCompressor::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        SnappyCompressor::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        SnappyCompressor::compression_type(self)
    }
}

pub struct SnappyCompressor {}

pub fn new_snappy_compressor() -> Box<SnappyCompressor> {
    Box::new(SnappyCompressor {})
}

fn write_literal_tag(buf: &mut Vec<u8>, len: usize) {
    if len == 0 {
        return;
    }
    let n = len - 1;
    if n < 60 {
        buf.push((n as u8) << 2);
    } else if n < 256 {
        buf.push(60 << 2);
        buf.push(n as u8);
    } else if n < 65536 {
        buf.push(61 << 2);
        buf.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n < 1 << 24 {
        buf.push(62 << 2);
        buf.push((n & 0xff) as u8);
        buf.push(((n >> 8) & 0xff) as u8);
        buf.push(((n >> 16) & 0xff) as u8);
    } else {
        buf.push(63 << 2);
        buf.extend_from_slice(&(n as u32).to_le_bytes());
    }
}

pub fn snappy_decompress_raw(
    compressed_data: Vec<u8>,
    result: &mut Vec<u8>,
) -> Result<isize, String> {
    let mut ip = 0usize;
    while ip < compressed_data.len() {
        let tag = compressed_data[ip];
        ip += 1;
        match tag & 0x03 {
            0 => {
                let mut len = (tag >> 2) as usize;
                if len < 60 {
                    len += 1;
                } else {
                    let extra = len - 59;
                    if ip + extra > compressed_data.len() {
                        return Err("incomplete literal length".to_string());
                    }
                    let mut n = 0usize;
                    for i in 0..extra {
                        n |= (compressed_data[ip + i] as usize) << (8 * i);
                    }
                    ip += extra;
                    len = n + 1;
                }
                if ip + len > compressed_data.len() {
                    return Err("incomplete literal".to_string());
                }
                result.extend_from_slice(&compressed_data[ip..ip + len]);
                ip += len;
            }
            1 => {
                if ip >= compressed_data.len() {
                    return Err("incomplete copy command".to_string());
                }
                let len = 4 + ((tag >> 2) & 0x07) as usize;
                let offset = (((tag & 0xe0) as usize) << 3) | compressed_data[ip] as usize;
                ip += 1;
                copy_from_history(result, offset, len)?;
            }
            2 => {
                if ip + 2 > compressed_data.len() {
                    return Err("incomplete copy command".to_string());
                }
                let len = 1 + (tag >> 2) as usize;
                let offset =
                    compressed_data[ip] as usize | ((compressed_data[ip + 1] as usize) << 8);
                ip += 2;
                copy_from_history(result, offset, len)?;
            }
            _ => {
                if ip + 4 > compressed_data.len() {
                    return Err("incomplete copy command".to_string());
                }
                let len = 1 + (tag >> 2) as usize;
                let offset = u32::from_le_bytes([
                    compressed_data[ip],
                    compressed_data[ip + 1],
                    compressed_data[ip + 2],
                    compressed_data[ip + 3],
                ]) as usize;
                ip += 4;
                copy_from_history(result, offset, len)?;
            }
        }
    }
    Ok(result.len() as isize)
}

fn copy_from_history(result: &mut Vec<u8>, offset: usize, len: usize) -> Result<(), String> {
    if offset == 0 || offset > result.len() {
        return Err("invalid copy offset".to_string());
    }
    let start = result.len() - offset;
    for i in 0..len {
        let b = result[start + i];
        result.push(b);
    }
    Ok(())
}

pub fn write_varint(buf: &mut Vec<u8>, value: isize) {
    let mut v = value.max(0) as u64;
    loop {
        if v < 0x80 {
            buf.push(v as u8);
            break;
        }
        buf.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
}

pub fn read_varint(data: Vec<u8>, start: isize) -> Result<(isize, isize), String> {
    let mut result = 0u64;
    let mut shift = 0u32;
    let mut pos = start.max(0) as usize;
    while pos < data.len() {
        let b = data[pos];
        result |= ((b & 0x7f) as u64) << shift;
        pos += 1;
        if b & 0x80 == 0 {
            return Ok((result as isize, (pos as isize) - start));
        }
        shift += 7;
        if shift >= 64 {
            return Err("snappy varint overflow".to_string());
        }
    }
    Err("incomplete snappy varint".to_string())
}
