// Kafka-compatible ZSTD compressor (delegates to zstd crate).

impl ZstdCompressorC {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        crate::infra::compression::zstd::new_zstd_compressor_with_level(self.level).compress(data)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        crate::infra::compression::zstd::new_zstd_compressor_with_level(self.level).decompress(data)
    }
    pub fn decompress_streaming(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        zstd::stream::decode_all(&data[..]).map_err(|e| format!("zstd decompression failed: {}", e))
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::zstd
    }
}

impl crate::infra::compression::Compressor for ZstdCompressorC {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        ZstdCompressorC::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        ZstdCompressorC::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        ZstdCompressorC::compression_type(self)
    }
}

pub const zstd_contentsize_unknown: u64 = u64::MAX;
pub const zstd_contentsize_error: u64 = u64::MAX - 1;

pub struct ZstdCompressorC {
    pub level: isize,
}

pub fn new_zstd_compressor_c() -> Box<ZstdCompressorC> {
    new_zstd_compressor_c_with_level(3)
}

pub fn new_zstd_compressor_c_with_level(level: isize) -> Box<ZstdCompressorC> {
    Box::new(ZstdCompressorC {
        level: level.clamp(1, 22),
    })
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
