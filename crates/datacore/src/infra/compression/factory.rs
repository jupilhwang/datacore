// Compressor factory.

pub fn new_compressor(
    compression_type: crate::infra::compression::CompressionType,
) -> Result<Box<dyn crate::infra::compression::Compressor>, String> {
    use crate::infra::compression::*;
    match compression_type {
        CompressionType::none => Ok(new_noop_compressor()),
        CompressionType::gzip => Ok(new_gzip_compressor()),
        CompressionType::snappy => Ok(new_snappy_compressor_c()),
        CompressionType::lz4 => Ok(new_lz4_compressor_c()),
        CompressionType::zstd => Ok(new_zstd_compressor_c()),
    }
}

pub fn new_compressor_with_level(
    compression_type: crate::infra::compression::CompressionType,
    level: isize,
) -> Result<Box<dyn crate::infra::compression::Compressor>, String> {
    use crate::infra::compression::*;
    match compression_type {
        CompressionType::none => Ok(new_noop_compressor()),
        CompressionType::gzip => Ok(new_gzip_compressor_with_level(level)),
        CompressionType::snappy => Ok(new_snappy_compressor_c()),
        CompressionType::lz4 => Ok(new_lz4_compressor_c()),
        CompressionType::zstd => Ok(new_zstd_compressor_c_with_level(level)),
    }
}

pub fn list_available_compressors() -> Vec<crate::infra::compression::CompressionType> {
    use crate::infra::compression::CompressionType;
    vec![
        CompressionType::none,
        CompressionType::gzip,
        CompressionType::snappy,
        CompressionType::lz4,
        CompressionType::zstd,
    ]
}
