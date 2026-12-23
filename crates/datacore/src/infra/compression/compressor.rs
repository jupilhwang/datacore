// Compression types, trait, and error helpers.

impl CompressionType {
    pub fn str(&self) -> String {
        match self {
            CompressionType::none => "none",
            CompressionType::gzip => "gzip",
            CompressionType::snappy => "snappy",
            CompressionType::lz4 => "lz4",
            CompressionType::zstd => "zstd",
        }
        .to_string()
    }
}

impl CompressorError {
    pub fn msg(&self) -> String {
        format!("{}: {}", self.typ, self.message)
    }
    pub fn code(&self) -> isize {
        match self.typ.as_str() {
            "invalid_input" => 1,
            "compression_failed" => 2,
            "decompression_failed" => 3,
            "unsupported_type" => 4,
            _ => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CompressionType {
    none = 0,
    gzip = 1,
    snappy = 2,
    lz4 = 3,
    zstd = 4,
}

pub fn compression_type_from_string(s: String) -> Result<CompressionType, String> {
    match s.to_lowercase().as_str() {
        "none" | "noop" | "" => Ok(CompressionType::none),
        "gzip" | "gz" => Ok(CompressionType::gzip),
        "snappy" => Ok(CompressionType::snappy),
        "lz4" => Ok(CompressionType::lz4),
        "zstd" | "zstandard" => Ok(CompressionType::zstd),
        _ => Err(format!("unknown compression type: {}", s)),
    }
}

pub fn compression_type_from_i16(val: i16) -> Result<CompressionType, String> {
    match val {
        0 => Ok(CompressionType::none),
        1 => Ok(CompressionType::gzip),
        2 => Ok(CompressionType::snappy),
        3 => Ok(CompressionType::lz4),
        4 => Ok(CompressionType::zstd),
        _ => Err(format!("unknown compression type value: {}", val)),
    }
}

pub trait Compressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String>;
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String>;
    fn compression_type(&mut self) -> CompressionType;
}

pub struct CompressorError {
    pub message: String,
    pub typ: String,
}

pub fn new_compressor_error(message: String, typ: String) -> CompressorError {
    CompressorError { message, typ }
}
