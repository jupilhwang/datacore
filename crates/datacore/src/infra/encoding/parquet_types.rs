// Parquet type definitions and conversions.

impl ParquetCompression {
    pub fn str(&self) -> String {
        match self {
            ParquetCompression::uncompressed => "uncompressed",
            ParquetCompression::snappy => "snappy",
            ParquetCompression::gzip => "gzip",
            ParquetCompression::lzo => "lzo",
            ParquetCompression::brotli => "brotli",
            ParquetCompression::lz4 => "lz4",
            ParquetCompression::zstd => "zstd",
        }
        .to_string()
    }
    pub fn to_thrift_codec(&self) -> i32 {
        match self {
            ParquetCompression::uncompressed => 0,
            ParquetCompression::snappy => 1,
            ParquetCompression::gzip => 2,
            ParquetCompression::lzo => 3,
            ParquetCompression::brotli => 4,
            ParquetCompression::lz4 => 5,
            ParquetCompression::zstd => 6,
        }
    }
}

impl ParquetDataType {
    pub fn to_physical_type(&self) -> i32 {
        match self {
            ParquetDataType::boolean => 0,
            ParquetDataType::int32 => 1,
            ParquetDataType::int64 => 2,
            ParquetDataType::float => 4,
            ParquetDataType::double => 5,
            ParquetDataType::binary | ParquetDataType::string => 6,
            ParquetDataType::timestamp_millis | ParquetDataType::timestamp_micros => 2,
        }
    }
    pub fn has_converted_type(&self) -> bool {
        matches!(
            self,
            ParquetDataType::string
                | ParquetDataType::timestamp_millis
                | ParquetDataType::timestamp_micros
        )
    }
    pub fn converted_type(&self) -> i32 {
        match self {
            ParquetDataType::string => 0,
            ParquetDataType::timestamp_millis => 9,
            _ => 0,
        }
    }
}

pub const parquet_type_boolean: i64 = 0;
pub const parquet_type_int32: i64 = 1;
pub const parquet_type_int64: i64 = 2;
pub const parquet_type_int96: i64 = 3;
pub const parquet_type_float: i64 = 4;
pub const parquet_type_double: i64 = 5;
pub const parquet_type_byte_array: i64 = 6;
pub const parquet_type_fixed_len_byte_array: i64 = 7;
pub const parquet_encoding_plain: i64 = 0;
pub const parquet_encoding_rle: i64 = 3;
pub const parquet_encoding_bit_packed: i64 = 4;
pub const parquet_compression_uncompressed: i64 = 0;
pub const parquet_compression_snappy: i64 = 1;
pub const parquet_compression_gzip: i64 = 2;
pub const parquet_compression_lzo: i64 = 3;
pub const parquet_compression_brotli: i64 = 4;
pub const parquet_compression_lz4: i64 = 5;
pub const parquet_compression_zstd: i64 = 6;
pub const parquet_page_data: i64 = 0;
pub const parquet_page_index: i64 = 1;
pub const parquet_page_dictionary: i64 = 2;
pub const parquet_page_data_v2: i64 = 3;
pub const parquet_required: i64 = 0;
pub const parquet_optional: i64 = 1;
pub const parquet_repeated: i64 = 2;
pub const parquet_converted_type_utf8: i64 = 0;
pub const parquet_converted_type_timestamp_millis: i64 = 9;
pub const parquet_magic: &'static str = "PAR1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetCompression {
    uncompressed,
    snappy,
    gzip,
    lzo,
    brotli,
    lz4,
    zstd,
}

pub fn parquet_compression_from_string(s: String) -> Result<ParquetCompression, String> {
    match s.to_lowercase().as_str() {
        "uncompressed" | "none" | "" => Ok(ParquetCompression::uncompressed),
        "snappy" => Ok(ParquetCompression::snappy),
        "gzip" | "gz" => Ok(ParquetCompression::gzip),
        "lzo" => Ok(ParquetCompression::lzo),
        "brotli" => Ok(ParquetCompression::brotli),
        "lz4" => Ok(ParquetCompression::lz4),
        "zstd" | "zstandard" => Ok(ParquetCompression::zstd),
        _ => Err(format!("unknown parquet compression: {}", s)),
    }
}

#[derive(Clone, Debug)]
pub struct ParquetSchema {
    pub columns: Vec<ParquetColumn>,
}

#[derive(Clone, Debug)]
pub struct ParquetColumn {
    pub name: String,
    pub typ: ParquetDataType,
    pub required: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetDataType {
    boolean,
    int32,
    int64,
    float,
    double,
    binary,
    string,
    timestamp_millis,
    timestamp_micros,
}

#[derive(Clone, Debug)]
pub struct ParquetRowGroup {
    pub row_count: isize,
    pub columns: Vec<ParquetColumnChunk>,
}

#[derive(Clone, Debug)]
pub struct ParquetColumnChunk {
    pub column_name: String,
    pub data_offset: i64,
    pub data_size: i64,
    pub value_count: i64,
    pub null_count: i64,
    pub min_value: String,
    pub max_value: String,
    pub min_bytes: Vec<u8>,
    pub max_bytes: Vec<u8>,
    pub compression: ParquetCompression,
}

#[derive(Clone, Debug)]
pub struct ParquetMetadata {
    pub schema: ParquetSchema,
    pub row_groups: Vec<ParquetRowGroup>,
    pub created_by: String,
    pub num_rows: i64,
    pub compression: ParquetCompression,
    pub file_size: i64,
}

#[derive(Clone, Debug)]
pub struct ParquetRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub topic: String,
    pub partition: isize,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: String,
}

#[derive(Clone, Debug)]
pub struct ParquetFileInfo {
    pub file_path: String,
    pub record_count: i64,
    pub file_size: i64,
    pub min_offset: i64,
    pub max_offset: i64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
    pub compression: String,
}
