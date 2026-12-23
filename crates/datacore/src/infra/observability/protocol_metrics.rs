// @generated from src/infra/observability/protocol_metrics.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ProtocolMetrics {
    pub fn record_request(
        &mut self,
        api_name: String,
        latency_ms: i64,
        success: bool,
        bytes_received: isize,
        bytes_sent: isize,
    ) {
        todo!()
    }
    pub fn reset(&mut self) {
        todo!()
    }
    pub fn get_summary(&mut self) -> String {
        todo!()
    }
}

pub struct ProtocolMetrics {
    pub api_requests_total: std::collections::HashMap<String, i64>,
    pub api_requests_failed: std::collections::HashMap<String, i64>,
    pub api_latency_sum: std::collections::HashMap<String, i64>,
    pub api_latency_count: std::collections::HashMap<String, i64>,
    pub errors_total: i64,
    pub bytes_received_total: i64,
    pub bytes_sent_total: i64,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_protocol_metrics() -> Box<ProtocolMetrics> {
    todo!()
}
