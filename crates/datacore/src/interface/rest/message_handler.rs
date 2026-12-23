// WebSocket, SSE, schema/iceberg API routing, and static file handling.

use std::collections::HashMap;
use std::io::Write;
use std::net::TcpStream;

fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

impl crate::interface::rest::RestServer {
    pub fn handle_websocket(
        &mut self,
        headers: HashMap<String, String>,
        client_ip: String,
        conn: TcpStream,
    ) {
        let conn_clone = match conn.try_clone() {
            Ok(c) => c,
            Err(e) => {
                self.send_error(conn, 500, 500, format!("connection clone failed: {}", e));
                return;
            }
        };
        match self.ws_handler.handle_upgrade(conn, headers, client_ip) {
            Ok(conn_id) => self.ws_handler.start_connection(conn_id, conn_clone),
            Err(e) => {
                let _ = conn_clone;
            }
        }
    }

    pub fn handle_ws_stats(&mut self, conn: TcpStream) {
        let stats = self.ws_handler.get_stats();
        let response = WSStatsResponse {
            active_connections: stats.active_connections,
            total_subscriptions: stats.total_subscriptions,
            messages_sent: stats.messages_sent,
            messages_received: stats.messages_received,
            bytes_sent: stats.bytes_sent,
            bytes_received: stats.bytes_received,
            connections_created: stats.connections_created,
            connections_closed: stats.connections_closed,
        };
        let body = serde_json::json!({
            "active_connections": response.active_connections,
            "total_subscriptions": response.total_subscriptions,
            "messages_sent": response.messages_sent,
            "messages_received": response.messages_received,
            "bytes_sent": response.bytes_sent,
            "bytes_received": response.bytes_received,
            "connections_created": response.connections_created,
            "connections_closed": response.connections_closed,
        })
        .to_string();
        self.send_json(conn, 200, body);
    }

    pub fn handle_sse(
        &mut self,
        path: String,
        query: HashMap<String, String>,
        _headers: HashMap<String, String>,
        client_ip: String,
        conn: TcpStream,
    ) {
        let topic = query
            .get("topic")
            .cloned()
            .or_else(|| {
                path.split('/')
                    .filter(|s| !s.is_empty())
                    .last()
                    .filter(|s| *s != "sse" && *s != "api")
                    .map(|s| s.to_string())
            })
            .unwrap_or_default();
        if topic.is_empty() {
            self.send_error(conn, 400, 400, "topic is required".to_string());
            return;
        }
        let partition = query.get("partition").and_then(|s| s.parse::<i32>().ok());
        let offset = query
            .get("offset")
            .cloned()
            .unwrap_or_else(|| "latest".to_string());
        let group_id = query
            .get("group_id")
            .or_else(|| query.get("group"))
            .cloned();
        let request = serde_json::json!({
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "group_id": group_id,
            "client_ip": client_ip,
        });
        self.sse_handler.handle_sse_request(request, query, false);
        let writer = crate::infra::protocol::http::new_sse_response_writer(conn);
        let conn_id = format!("sse-{}", now_nanos());
        self.sse_handler.start_streaming(conn_id, *writer);
    }

    pub fn handle_sse_stats(&mut self, conn: TcpStream) {
        let stats = self.sse_handler.get_stats();
        let response = SSEStatsResponse {
            active_connections: stats.active_connections,
            total_subscriptions: stats.total_subscriptions,
            messages_sent: stats.messages_sent,
            bytes_sent: stats.bytes_sent,
            connections_created: stats.connections_created,
            connections_closed: stats.connections_closed,
        };
        let body = serde_json::json!({
            "active_connections": response.active_connections,
            "total_subscriptions": response.total_subscriptions,
            "messages_sent": response.messages_sent,
            "bytes_sent": response.bytes_sent,
            "connections_created": response.connections_created,
            "connections_closed": response.connections_closed,
        })
        .to_string();
        self.send_json(conn, 200, body);
    }

    pub fn handle_iceberg_catalog_api(
        &mut self,
        method: String,
        path: String,
        _headers: HashMap<String, String>,
        body: String,
        conn: TcpStream,
    ) {
        let stripped = path
            .strip_prefix("/api/iceberg")
            .or_else(|| path.strip_prefix("/iceberg"))
            .unwrap_or(&path);
        let sub_path = if stripped.is_empty() || stripped.starts_with('/') {
            stripped.to_string()
        } else {
            format!("/{}", stripped)
        };
        let (status, body) = self
            .iceberg_catalog_api
            .handle_request(method, sub_path, body);
        self.send_json(conn, status, body);
    }

    pub fn handle_schema_api(
        &mut self,
        method: String,
        path: String,
        _headers: HashMap<String, String>,
        body: String,
        conn: TcpStream,
    ) {
        let stripped = path
            .strip_prefix("/api/schema")
            .or_else(|| path.strip_prefix("/schema-registry"))
            .unwrap_or(&path);
        let sub_path = if stripped.is_empty() || stripped.starts_with('/') {
            stripped.to_string()
        } else {
            format!("/{}", stripped)
        };
        let (status, body) = self.schema_api.handle_request(method, sub_path, body);
        self.send_json(conn, status, body);
    }

    pub fn serve_static_file(&self, path: String, mut conn: TcpStream) {
        let rel = path.trim_start_matches('/');
        let rel = if rel.is_empty() { "index.html" } else { rel };
        if rel.split('/').any(|c| c == "..") {
            self.send_error(conn, 400, 400, "invalid path".to_string());
            return;
        }
        let full = format!("{}/{}", self.config.static_dir.trim_end_matches('/'), rel);
        match std::fs::read(&full) {
            Ok(data) => {
                let content_type = get_content_type(rel.to_string());
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    content_type,
                    data.len()
                );
                let _ = conn.write_all(header.as_bytes());
                let _ = conn.write_all(&data);
                let _ = conn.flush();
            }
            Err(_) => self.send_error(conn, 404, 404, "file not found".to_string()),
        }
    }
}

pub struct SSEStatsResponse {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub messages_sent: i64,
    pub bytes_sent: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
}

pub struct WSStatsResponse {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub messages_sent: i64,
    pub messages_received: i64,
    pub bytes_sent: i64,
    pub bytes_received: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
}

pub fn get_content_type(path: String) -> String {
    let ext = path.rsplit('.').next().unwrap_or("").to_lowercase();
    match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "json" => "application/json",
        "txt" => "text/plain; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "wasm" => "application/wasm",
        "ico" => "image/x-icon",
        _ => "application/octet-stream",
    }
    .to_string()
}
