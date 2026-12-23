// @generated from src/service/port/schema_encoder_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait SchemaEncoderPort {
    fn encode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn decode(&mut self, data: Vec<u8>, schema_str: String) -> Result<Vec<u8>, String>
    where
        Self: Sized;
}
