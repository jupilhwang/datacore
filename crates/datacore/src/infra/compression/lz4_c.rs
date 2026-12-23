// Kafka-compatible LZ4 frame compressor (delegates to pure Rust implementation).

impl Lz4CompressorC {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        crate::infra::compression::lz4::new_lz4_compressor().compress(data)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let actual = if has_kafka_lz4_prefix(data.clone()) {
            data[4..].to_vec()
        } else {
            data
        };
        crate::infra::compression::lz4::new_lz4_compressor().decompress(actual)
    }
    pub fn decompress_lz4_frame(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        crate::infra::compression::lz4::new_lz4_compressor().decompress(data)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::lz4
    }
}

impl crate::infra::compression::Compressor for Lz4CompressorC {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Lz4CompressorC::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Lz4CompressorC::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        Lz4CompressorC::compression_type(self)
    }
}

pub struct Lz4CompressorC {}

pub fn new_lz4_compressor_c() -> Box<Lz4CompressorC> {
    Box::new(Lz4CompressorC {})
}

pub const lz4_frame_magic: &'static [u8] = &[4, 34, 77, 24];

pub fn has_kafka_lz4_prefix(data: Vec<u8>) -> bool {
    if data.len() < 8 {
        return false;
    }
    if data[0..4] == [4, 34, 77, 24] {
        return false;
    }
    data[4..8] == [4, 34, 77, 24]
}
