// Prometheus-style metrics endpoint.

use std::io::Write;

impl crate::interface::rest::RestServer {
    pub fn handle_metrics(&self, mut conn: std::net::TcpStream) {
        let uptime = ((std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0))
            - self.start_time / 1000)
            .max(0);
        let body = format!(
            "# HELP datacore_uptime_seconds Server uptime in seconds\n# TYPE datacore_uptime_seconds gauge\ndatacore_uptime_seconds {}\n# HELP datacore_ready Server readiness\n# TYPE datacore_ready gauge\ndatacore_ready {}\n",
            uptime,
            if self.ready { 1 } else { 0 }
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = conn.write_all(response.as_bytes());
        let _ = conn.flush();
    }
}
