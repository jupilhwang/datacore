// @generated from src/service/schema/encoder.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub enum Format {
    avro,
    protobuf,
    json,
}

pub trait Encoder {
    fn encode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn decode(&mut self, data: Vec<u8>, schema: String) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn format(&mut self) -> Format
    where
        Self: Sized;
}

pub const err_invalid_schema: &'static str = "";

pub const err_encoding_failed: &'static str = "";

pub const err_decoding_failed: &'static str = "";
