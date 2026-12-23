// Compression port helpers.

pub const compression_none: i64 = 0;
pub const compression_gzip: i64 = 1;
pub const compression_snappy: i64 = 2;
pub const compression_lz4: i64 = 3;
pub const compression_zstd: i64 = 4;

pub trait CompressionPort {
    fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String>;
    fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String>;
}

pub fn compression_type_name(compression_type: i16) -> String {
    match compression_type {
        0 => "none",
        1 => "gzip",
        2 => "snappy",
        3 => "lz4",
        4 => "zstd",
        _ => "unknown",
    }
    .to_string()
}

pub fn compression_type_from_string(s: String) -> Result<i16, String> {
    match s.to_lowercase().as_str() {
        "none" | "noop" | "" => Ok(0),
        "gzip" | "gz" => Ok(1),
        "snappy" => Ok(2),
        "lz4" => Ok(3),
        "zstd" | "zstandard" => Ok(4),
        _ => Err(format!("unknown compression type: {}", s)),
    }
}

pub fn validate_compression_type(val: i16) -> Result<i16, String> {
    if (0..=4).contains(&val) {
        Ok(val)
    } else {
        Err(format!("invalid compression type: {}", val))
    }
}
