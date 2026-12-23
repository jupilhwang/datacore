// ZSTD compressor using the zstd crate.

impl ZstdCompressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let level = self.level.clamp(1, 22) as i32;
        zstd::stream::encode_all(&data[..], level)
            .map_err(|e| format!("zstd compression failed: {}", e))
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        if data.len() < 4 || u32::from_le_bytes([data[0], data[1], data[2], data[3]]) != 0xfd2fb528
        {
            return Ok(data);
        }
        zstd::stream::decode_all(&data[..]).map_err(|e| format!("zstd decompression failed: {}", e))
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::zstd
    }
}

impl crate::infra::compression::Compressor for ZstdCompressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        ZstdCompressor::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        ZstdCompressor::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        ZstdCompressor::compression_type(self)
    }
}

pub struct ZstdCompressor {
    pub level: isize,
}

pub const zstd_magic_number: i64 = 4247762216;

pub fn new_zstd_compressor() -> Box<ZstdCompressor> {
    new_zstd_compressor_with_level(3)
}

pub fn new_zstd_compressor_with_level(level: isize) -> Box<ZstdCompressor> {
    Box::new(ZstdCompressor {
        level: level.clamp(1, 22),
    })
}

pub fn zstd_decompress_block(compressed_data: Vec<u8>) -> Result<Vec<u8>, String> {
    new_zstd_compressor().decompress(compressed_data)
}
