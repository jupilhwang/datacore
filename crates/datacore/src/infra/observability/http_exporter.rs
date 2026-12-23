// Prometheus HTTP exporter.

impl MetricsServer {
    pub fn start(&self) -> Result<(), String> {
        let addr = format!("{}:{}", self.host, self.port);
        let listener = std::net::TcpListener::bind(&addr)
            .map_err(|e| format!("failed to bind metrics server {}: {}", addr, e))?;
        eprintln!(
            "[Metrics] Starting Prometheus exporter on http://{}/metrics",
            addr
        );
        for incoming in listener.incoming() {
            if let Ok(conn) = incoming {
                let host = self.host.clone();
                let port = self.port;
                std::thread::spawn(move || {
                    let server = MetricsServer { host, port };
                    server.handle_connection(conn);
                });
            }
        }
        Ok(())
    }
    pub fn start_background(&self) {
        let host = self.host.clone();
        let port = self.port;
        std::thread::spawn(move || {
            let server = MetricsServer { host, port };
            if let Err(e) = server.start() {
                eprintln!("[Metrics] Failed to start metrics server: {}", e);
            }
        });
    }
    pub fn handle_connection(&self, mut conn: std::net::TcpStream) {
        use std::io::{Read, Write};
        let mut buf = [0u8; http_read_buffer_size as usize];
        let Ok(n) = conn.read(&mut buf) else {
            return;
        };
        if n == 0 {
            return;
        }
        let request = String::from_utf8_lossy(&buf[..n]);
        let first_line = request.lines().next().unwrap_or("");
        let mut parts = first_line.split(' ');
        let _method = parts.next();
        let path = parts.next().unwrap_or("/");
        let response = match path {
            "/metrics" => self.metrics_response(),
            "/health" | "/healthz" => self.health_response(),
            "/ready" | "/readyz" => self.ready_response(),
            _ => self.not_found_response(),
        };
        let _ = conn.write_all(response.as_bytes());
        let _ = conn.flush();
    }
    pub fn metrics_response(&self) -> String {
        let body = crate::infra::observability::metrics::get_registry().export_prometheus();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        )
    }
    pub fn health_response(&self) -> String {
        let body = "{\"status\":\"healthy\"}";
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        )
    }
    pub fn ready_response(&self) -> String {
        let body = "{\"status\":\"ready\"}";
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        )
    }
    pub fn not_found_response(&self) -> String {
        let body = "Not Found";
        format!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        )
    }
}

pub const http_read_buffer_size: i64 = 4096;

pub struct MetricsServer {
    pub host: String,
    pub port: isize,
}

pub fn new_metrics_server(host: String, port: isize) -> MetricsServer {
    MetricsServer { host, port }
}
