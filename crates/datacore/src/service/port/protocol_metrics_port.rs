// @generated from src/service/port/protocol_metrics_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait ProtocolMetricsPort {
    fn record_request(
        &mut self,
        api_name: String,
        latency_ms: i64,
        success: bool,
        bytes_received: isize,
        bytes_sent: isize,
    ) where
        Self: Sized;
    fn get_summary(&mut self) -> String
    where
        Self: Sized;
    fn reset(&mut self)
    where
        Self: Sized;
}
