// Compression plugin adapter (external dynamic codec via JSON RPC).

use crate::service::port::CompressionPort;
use serde_json::{json, Value};

pub struct PluginCompressionAdapter {
    instance: crate::infra::plugins::PluginInstance,
}

impl PluginCompressionAdapter {
    pub fn new(instance: crate::infra::plugins::PluginInstance) -> Self {
        Self { instance }
    }

    pub fn metadata(&self) -> crate::infra::plugins::PluginMetadata {
        self.instance.plugin().metadata()
    }

    fn data_from_result(result: &Value) -> Result<Vec<u8>, String> {
        let value = result
            .get("data")
            .ok_or_else(|| "compression plugin result missing 'data'".to_string())?;
        serde_json::from_value::<Vec<u8>>(value.clone())
            .map_err(|e| format!("invalid byte array from compression plugin: {}", e))
    }
}

impl CompressionPort for PluginCompressionAdapter {
    fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        let result = self.instance.call_ok(
            "compress",
            json!({"data": data, "compression_type": compression_type}),
        )?;
        Self::data_from_result(&result)
    }

    fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        let result = self.instance.call_ok(
            "decompress",
            json!({"data": data, "compression_type": compression_type}),
        )?;
        Self::data_from_result(&result)
    }
}
