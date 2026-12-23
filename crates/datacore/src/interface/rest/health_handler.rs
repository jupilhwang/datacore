// Health, readiness, and liveness endpoints.

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::interface::rest::RestServer {
    pub fn handle_health(&mut self, conn: std::net::TcpStream) {
        let storage_status = match self.storage.health_check() {
            Ok(crate::service::port::HealthStatus::healthy) => "healthy",
            Ok(crate::service::port::HealthStatus::degraded) => "degraded",
            Ok(crate::service::port::HealthStatus::unhealthy) => "unhealthy",
            Err(_) => "unhealthy",
        };
        let uptime = ((now_ms() - self.start_time) / 1000).max(0);
        let response = HealthResponse {
            status: storage_status.to_string(),
            storage: storage_status.to_string(),
            uptime_seconds: uptime,
            version: app_version.to_string(),
        };
        let body = serde_json::json!({
            "status": response.status,
            "storage": response.storage,
            "uptime_seconds": response.uptime_seconds,
            "version": response.version,
        })
        .to_string();
        self.send_json(conn, 200, body);
    }

    pub fn handle_ready(&mut self, conn: std::net::TcpStream) {
        let response = ReadyResponse {
            ready: self.ready,
            reason: if self.ready {
                String::new()
            } else {
                "not ready".to_string()
            },
        };
        let body =
            serde_json::json!({"ready": response.ready, "reason": response.reason}).to_string();
        let status = if response.ready { 200 } else { 503 };
        self.send_json(conn, status, body);
    }

    pub fn handle_live(&mut self, conn: std::net::TcpStream) {
        let response = LiveResponse { alive: true };
        self.send_json(
            conn,
            200,
            serde_json::json!({"alive": response.alive}).to_string(),
        );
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
