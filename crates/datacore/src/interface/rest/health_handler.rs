// @generated from src/interface/rest/health_handler.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl crate::interface::rest::RestServer {
    pub fn handle_health(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn handle_ready(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn handle_live(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
}

pub const app_version: &'static str = "0.50.2";

pub struct HealthResponse {
    pub status: String,
    pub storage: String,
    pub uptime_seconds: i64,
    pub version: String,
}

pub struct ReadyResponse {
    pub ready: bool,
    pub reason: String,
}

pub struct LiveResponse {
    pub alive: bool,
}
