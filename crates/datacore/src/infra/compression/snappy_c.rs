// Kafka-compatible Snappy compressor (xerial / PPY framing + raw blocks).

use crate::infra::compression::snappy::{
    new_snappy_compressor, read_varint, snappy_decompress_raw, write_varint,
};

impl SnappyCompressorC {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let raw = new_snappy_compressor().compress(data)?;
        let mut out = Vec::with_capacity(16 + 4 + raw.len());
        out.extend_from_slice(&[0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0]);
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&(raw.len() as i32).to_be_bytes());
        out.extend_from_slice(&raw);
        Ok(out)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        if is_xerial_snappy(data.clone()) {
            return self.decompress_xerial(data);
        }
        self.decompress_raw(data)
    }
    pub fn decompress_xerial(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if is_ppy_snappy(data.clone()) {
            self.decompress_xerial_ppy(data)
        } else {
            self.decompress_xerial_new(data)
        }
    }
    pub fn decompress_xerial_new(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        let mut result = Vec::new();
        let mut pos = xerial_snappy_header_len as usize;
        while pos < data.len() {
            if pos + 4 > data.len() {
                return Err(format!(
                    "snappy xerial: truncated chunk header at offset {}",
                    pos
                ));
            }
            let compressed_len = read_be_i32(data.clone(), pos as isize);
            pos += 4;
            if compressed_len <= 0 || pos + compressed_len as usize > data.len() {
                return Err(format!(
                    "snappy xerial: invalid compressed_len={} at offset {}",
                    compressed_len,
                    pos - 4
                ));
            }
            let chunk = data[pos..pos + compressed_len as usize].to_vec();
            pos += compressed_len as usize;
            result.extend_from_slice(&self.decompress_raw(chunk)?);
        }
        Ok(result)
    }
    pub fn decompress_xerial_ppy(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        let mut result = Vec::new();
        let mut pos = snappy_ppy_header_len as usize;
        while pos < data.len() {
            if pos + 4 > data.len() {
                return Err(format!(
                    "snappy ppy: truncated chunk header at offset {}",
                    pos
                ));
            }
            let compressed_len = read_be_i32(data.clone(), pos as isize);
            pos += 4;
            if compressed_len <= 0 || pos + compressed_len as usize > data.len() {
                return Err(format!(
                    "snappy ppy: invalid compressed_len={} at offset {}",
                    compressed_len,
                    pos - 4
                ));
            }
            let chunk = data[pos..pos + compressed_len as usize].to_vec();
            pos += compressed_len as usize;
            result.extend_from_slice(&self.decompress_raw(chunk)?);
        }
        Ok(result)
    }
    pub fn decompress_raw(&self, snappy_data: Vec<u8>) -> Result<Vec<u8>, String> {
        if snappy_data.is_empty() {
            return Ok(Vec::new());
        }
        let (uncompressed_len, bytes_read) = read_varint(snappy_data.clone(), 0)?;
        if uncompressed_len <= 0 {
            return Ok(Vec::new());
        }
        let start = bytes_read as usize;
        if start >= snappy_data.len() {
            return Err("invalid snappy data: incomplete".to_string());
        }
        let mut result = Vec::with_capacity(uncompressed_len as usize);
        snappy_decompress_raw(snappy_data[start..].to_vec(), &mut result)?;
        Ok(result)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::snappy
    }
}

impl crate::infra::compression::Compressor for SnappyCompressorC {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        SnappyCompressorC::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        SnappyCompressorC::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        SnappyCompressorC::compression_type(self)
    }
}

pub struct SnappyCompressorC {}

pub fn new_snappy_compressor_c() -> Box<SnappyCompressorC> {
    Box::new(SnappyCompressorC {})
}

pub const xerial_snappy_magic: &'static [u8] = &[130, 83, 78, 65, 80, 80, 89, 0];
pub const xerial_snappy_header_len: i64 = 16;
pub const snappy_ppy_magic: &'static [u8] = &[80, 80, 89, 0];
pub const snappy_ppy_header_len: i64 = 12;

pub fn is_xerial_snappy(data: Vec<u8>) -> bool {
    if data.len() >= 16 && data[..8] == xerial_snappy_magic[..] {
        return true;
    }
    is_ppy_snappy(data)
}

pub fn is_ppy_snappy(data: Vec<u8>) -> bool {
    data.len() >= 4 && data[..4] == snappy_ppy_magic[..]
}

pub fn read_be_i32(data: Vec<u8>, offset: isize) -> i32 {
    let o = offset.max(0) as usize;
    if o + 4 > data.len() {
        return 0;
    }
    i32::from_be_bytes([data[o], data[o + 1], data[o + 2], data[o + 3]])
}

pub fn snappy_max_compressed_length(input_len: isize) -> isize {
    input_len + (input_len >> 6) + 32
}

// Re-export helpers for callers using write_varint on buffers.
pub fn write_snappy_varint(buf: &mut Vec<u8>, value: isize) {
    write_varint(buf, value);
}
