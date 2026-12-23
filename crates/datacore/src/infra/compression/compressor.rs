// @generated from src/infra/compression/compressor.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl CompressionType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl CompressorError {
    pub fn msg(&self) -> String {
        todo!()
    }
    pub fn code(&self) -> isize {
        todo!()
    }
}

pub enum CompressionType {
    none = 0,
    gzip = 1,
    snappy = 2,
    lz4 = 3,
    zstd = 4,
}

pub fn compression_type_from_string(s: String) -> Result<CompressionType, String> {
    todo!()
}

pub fn compression_type_from_i16(val: i16) -> Result<CompressionType, String> {
    todo!()
}

pub trait Compressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn compression_type(&mut self) -> CompressionType
    where
        Self: Sized;
}

pub struct CompressorError {
    pub message: String,
    pub typ: String,
}

pub fn new_compressor_error(message: String, typ: String) -> CompressorError {
    todo!()
}
