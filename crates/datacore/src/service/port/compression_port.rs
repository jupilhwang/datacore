// @generated from src/service/port/compression_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub const compression_none: i64 = 0;

pub const compression_gzip: i64 = 1;

pub const compression_snappy: i64 = 2;

pub const compression_lz4: i64 = 3;

pub const compression_zstd: i64 = 4;

pub trait CompressionPort {
    fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String>
    where
        Self: Sized;
}

pub fn compression_type_name(compression_type: i16) -> String {
    todo!()
}

pub fn compression_type_from_string(s: String) -> Result<i16, String> {
    todo!()
}

pub fn validate_compression_type(val: i16) -> Result<i16, String> {
    todo!()
}
