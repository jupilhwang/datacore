// @generated from src/infra/compression/noop.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl NoopCompressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        todo!()
    }
}

pub struct NoopCompressor {}

pub fn new_noop_compressor() -> Box<NoopCompressor> {
    todo!()
}
