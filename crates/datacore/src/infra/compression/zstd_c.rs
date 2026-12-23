// @generated from src/infra/compression/zstd_c.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ZstdCompressorC {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn decompress_streaming(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        todo!()
    }
}

pub const zstd_contentsize_unknown: &'static str = "";

pub const zstd_contentsize_error: &'static str = "";

pub struct ZstdCompressorC {
    pub level: isize,
}

pub fn new_zstd_compressor_c() -> Box<ZstdCompressorC> {
    todo!()
}

pub fn new_zstd_compressor_c_with_level(level: isize) -> Box<ZstdCompressorC> {
    todo!()
}

pub const zstd_int_max: i64 = 2147483647;

pub struct ZstdInBuffer {
    pub src: serde_json::Value,
    pub size: usize,
    pub pos: usize,
}

pub struct ZstdOutBuffer {
    pub dst: serde_json::Value,
    pub size: usize,
    pub pos: usize,
}
