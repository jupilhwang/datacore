// DataCore Rust implementation.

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
    fn get_summary(&mut self) -> String;
    fn reset(&mut self);
}
