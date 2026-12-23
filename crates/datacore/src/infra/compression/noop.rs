// Noop pass-through compressor.

impl NoopCompressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Ok(data)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Ok(data)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::none
    }
}

impl crate::infra::compression::Compressor for NoopCompressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        NoopCompressor::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        NoopCompressor::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        NoopCompressor::compression_type(self)
    }
}

pub struct NoopCompressor {}

pub fn new_noop_compressor() -> Box<NoopCompressor> {
    Box::new(NoopCompressor {})
}
