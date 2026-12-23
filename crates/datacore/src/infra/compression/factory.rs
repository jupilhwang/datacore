// @generated from src/infra/compression/factory.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn new_compressor(
    compression_type: crate::infra::compression::CompressionType,
) -> Result<Box<dyn crate::infra::compression::Compressor>, String> {
    todo!()
}

pub fn new_compressor_with_level(
    compression_type: crate::infra::compression::CompressionType,
    level: isize,
) -> Result<Box<dyn crate::infra::compression::Compressor>, String> {
    todo!()
}

pub fn list_available_compressors() -> Vec<crate::infra::compression::CompressionType> {
    todo!()
}
