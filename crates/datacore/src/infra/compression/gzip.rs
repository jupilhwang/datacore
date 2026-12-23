// Gzip compressor using flate2.

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::{Read, Write};

impl GzipCompressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let level = self.level.clamp(1, 9) as u32;
        let mut enc = GzEncoder::new(Vec::new(), Compression::new(level));
        enc.write_all(&data)
            .map_err(|e| format!("gzip compression failed: {}", e))?;
        enc.finish()
            .map_err(|e| format!("gzip compression failed: {}", e))
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let actual: &[u8] = if has_kafka_gzip_prefix(data.clone()) {
            &data[4..]
        } else {
            &data[..]
        };
        let mut dec = GzDecoder::new(actual);
        let mut out = Vec::new();
        dec.read_to_end(&mut out)
            .map_err(|e| format!("gzip decompression failed: {}", e))?;
        Ok(out)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::gzip
    }
}

impl crate::infra::compression::Compressor for GzipCompressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        GzipCompressor::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        GzipCompressor::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        GzipCompressor::compression_type(self)
    }
}

pub const gzip_magic_0: i64 = 31;
pub const gzip_magic_1: i64 = 139;

pub struct GzipCompressor {
    pub level: isize,
}

pub fn new_gzip_compressor() -> Box<GzipCompressor> {
    new_gzip_compressor_with_level(6)
}

pub fn new_gzip_compressor_with_level(level: isize) -> Box<GzipCompressor> {
    Box::new(GzipCompressor {
        level: level.clamp(1, 9),
    })
}

pub fn has_kafka_gzip_prefix(data: Vec<u8>) -> bool {
    if data.len() < 6 {
        return false;
    }
    if data[0] == 0x1f && data[1] == 0x8b {
        return false;
    }
    data[4] == 0x1f && data[5] == 0x8b
}
