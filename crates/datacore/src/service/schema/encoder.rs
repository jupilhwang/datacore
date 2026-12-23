// DataCore Rust implementation.

pub enum Format {
    avro,
    protobuf,
    json,
}

pub trait Encoder {
    fn encode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String>;
    fn decode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String>;
    fn format(&mut self) -> Format;
}

pub const err_invalid_schema: &'static str = "";

pub const err_encoding_failed: &'static str = "";

pub const err_decoding_failed: &'static str = "";
