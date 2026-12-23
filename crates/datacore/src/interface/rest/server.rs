// HTTP REST server routing and response helpers.

use crate::domain::{CompatibilityLevel, Schema, SchemaType, SubjectConfig};
use crate::service::port::{
    IcebergCatalog, IcebergMetadata, IcebergPartitionSpec, IcebergSchema, IcebergTableIdentifier,
    SchemaRegistryRestPort,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn reason_phrase(status: isize) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        422 => "Unprocessable Entity",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    }
}

impl RestServer {
    pub fn set_schema_api(&mut self, api: Box<crate::interface::rest::SchemaAPI>) {
        self.schema_api = api;
    }

    pub fn set_iceberg_catalog_api(&mut self, api: Box<crate::interface::rest::IcebergCatalogAPI>) {
        self.iceberg_catalog_api = api;
    }

    pub fn start(&mut self) -> Result<(), String> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let listener =
            TcpListener::bind(&addr).map_err(|e| format!("bind {} failed: {}", addr, e))?;
        self.running = true;
        self.ready = true;
        self.start_time = now_ms();
        for stream in listener.incoming() {
            if !self.running {
                break;
            }
            if let Ok(stream) = stream {
                self.handle_connection(stream);
            }
        }
        Ok(())
    }

    pub fn start_background(&mut self) {
        self.running = true;
        self.ready = true;
        if self.start_time == 0 {
            self.start_time = now_ms();
        }
    }

    pub fn stop(&mut self) {
        self.running = false;
        self.ready = false;
    }

    pub fn handle_connection(&mut self, mut conn: TcpStream) {
        let _ = conn.set_read_timeout(Some(Duration::from_secs(5)));
        let client_ip = conn
            .peer_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut header_end: Option<usize> = None;
        loop {
            match conn.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        break;
                    }
                    if buf.len() > 64 * 1024 {
                        self.send_error(conn, 400, 400, "request headers too large".to_string());
                        return;
                    }
                }
                Err(_) => {
                    return;
                }
            }
        }
        let Some(header_end) = header_end else {
            self.send_error(conn, 400, 400, "malformed request".to_string());
            return;
        };
        let head = String::from_utf8_lossy(&buf[..header_end - 4]).to_string();
        let mut lines = head.lines();
        let Some(request_line) = lines.next() else {
            self.send_error(conn, 400, 400, "empty request".to_string());
            return;
        };
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("GET").to_uppercase();
        let target = parts.next().unwrap_or("/").to_string();
        let (path, query_str) = match target.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (target.clone(), String::new()),
        };
        let query = parse_query_string(query_str);
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_lowercase(), v.trim().to_string());
            }
        }
        let content_length = match self.get_content_length(headers.clone()) {
            Ok(n) => n as usize,
            Err(e) => {
                self.send_error(conn, 413, 413, e);
                return;
            }
        };
        let mut body_bytes = buf[header_end..].to_vec();
        while body_bytes.len() < content_length {
            match conn.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => body_bytes.extend_from_slice(&tmp[..n]),
                Err(_) => break,
            }
        }
        body_bytes.truncate(content_length);
        let body = String::from_utf8_lossy(&body_bytes).to_string();
        let parsed = ParsedRequest {
            method,
            path,
            query,
            headers,
            body,
        };
        self.route_request(parsed, client_ip, conn);
    }

    pub fn route_request(&mut self, parsed: ParsedRequest, client_ip: String, conn: TcpStream) {
        let path = parsed.path.clone();
        let method = parsed.method.clone();
        if path == "/health" || path == "/api/health" {
            self.handle_health(conn);
            return;
        }
        if path == "/ready" || path == "/api/ready" {
            self.handle_ready(conn);
            return;
        }
        if path == "/live" || path == "/api/live" {
            self.handle_live(conn);
            return;
        }
        if path == "/metrics" || path == "/api/metrics" {
            self.handle_metrics(conn);
            return;
        }
        if path == "/api/topics"
            || path.starts_with("/api/topics/")
            || path == "/topics"
            || path.starts_with("/topics/")
        {
            self.handle_topics_api(
                parsed.method,
                parsed.path,
                parsed.query,
                parsed.headers,
                parsed.body,
                conn,
            );
            return;
        }
        if path == "/ws" || path == "/api/ws" {
            self.handle_websocket(parsed.headers, client_ip, conn);
            return;
        }
        if path == "/api/ws/stats" {
            self.handle_ws_stats(conn);
            return;
        }
        if path == "/sse"
            || path.starts_with("/sse/")
            || path == "/api/sse"
            || path.starts_with("/api/sse/")
        {
            if path.ends_with("/stats") {
                self.handle_sse_stats(conn);
            } else {
                self.handle_sse(parsed.path, parsed.query, parsed.headers, client_ip, conn);
            }
            return;
        }
        if path == "/api/sse/stats" {
            self.handle_sse_stats(conn);
            return;
        }
        if path.starts_with("/api/iceberg")
            || path.starts_with("/iceberg")
            || path.starts_with("/v1/")
        {
            self.handle_iceberg_catalog_api(
                parsed.method,
                parsed.path,
                parsed.headers,
                parsed.body,
                conn,
            );
            return;
        }
        if path.starts_with("/api/schema")
            || path.starts_with("/schema-registry")
            || path.starts_with("/subjects")
            || path.starts_with("/schemas")
            || path.starts_with("/config")
            || path.starts_with("/compatibility")
        {
            self.handle_schema_api(
                parsed.method,
                parsed.path,
                parsed.headers,
                parsed.body,
                conn,
            );
            return;
        }
        if method == "GET" {
            self.serve_static_file(path, conn);
        } else {
            self.send_error(conn, 404, 404, "not found".to_string());
        }
    }

    pub fn get_content_length(&self, headers: HashMap<String, String>) -> Result<isize, String> {
        for (k, v) in headers {
            if k.to_lowercase() == "content-length" {
                let len: isize = v
                    .trim()
                    .parse()
                    .map_err(|_| "invalid Content-Length".to_string())?;
                if len < 0 {
                    return Err("negative Content-Length".to_string());
                }
                if len as i64 > max_rest_body_size {
                    return Err("request body too large".to_string());
                }
                return Ok(len);
            }
        }
        Ok(0)
    }

    pub fn send_json(&self, mut conn: TcpStream, status: isize, body: String) {
        let response = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\n\r\n{}",
            status,
            reason_phrase(status),
            body.len(),
            body
        );
        let _ = conn.write_all(response.as_bytes());
        let _ = conn.flush();
    }

    pub fn send_error(&self, conn: TcpStream, status: isize, error_code: isize, message: String) {
        let body = serde_json::json!({"error_code": error_code, "message": message}).to_string();
        self.send_json(conn, status, body);
    }
}

pub const max_rest_body_size: i64 = 1048576;

pub trait SSEHandlerPort {
    fn handle_sse_request(
        &mut self,
        request: serde_json::Value,
        arg1: HashMap<String, String>,
        arg2: bool,
    );
    fn start_streaming(
        &mut self,
        conn_id: String,
        writer: crate::infra::protocol::http::SSEResponseWriter,
    );
    fn get_stats(&mut self) -> crate::service::port::StreamingStats;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>;
}

pub trait WebSocketHandlerPort {
    fn handle_upgrade(
        &mut self,
        conn: TcpStream,
        headers: HashMap<String, String>,
        client_ip: String,
    ) -> Result<String, String>;
    fn start_connection(&mut self, conn_id: String, conn: TcpStream);
    fn get_stats(&mut self) -> crate::service::port::WebSocketServiceStats;
}

pub struct RestServerConfig {
    pub host: String,
    pub port: isize,
    pub max_connections: isize,
    pub static_dir: String,
    pub sse_config: crate::domain::SSEConfig,
    pub ws_config: crate::domain::WebSocketConfig,
}

pub struct RestServer {
    pub config: RestServerConfig,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub sse_handler: Box<dyn SSEHandlerPort>,
    pub ws_handler: Box<dyn WebSocketHandlerPort>,
    pub schema_api: Box<crate::interface::rest::SchemaAPI>,
    pub iceberg_catalog_api: Box<crate::interface::rest::IcebergCatalogAPI>,
    pub start_time: i64,
    pub running: bool,
    pub ready: bool,
}

pub struct ParsedRequest {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: String,
}

pub struct RestErrorResponse {
    pub error_code: isize,
    pub message: String,
}

struct NoopSchemaRegistry;

impl SchemaRegistryRestPort for NoopSchemaRegistry {
    fn list_subjects(&mut self) -> Vec<String> {
        Vec::new()
    }
    fn list_versions(&mut self, _subject: String) -> Result<Vec<isize>, String> {
        Err("schema registry not configured".to_string())
    }
    fn delete_subject(&mut self, _subject: String) -> Result<Vec<isize>, String> {
        Err("schema registry not configured".to_string())
    }
    fn register(
        &mut self,
        _subject: String,
        _schema_str: String,
        _schema_type: SchemaType,
    ) -> Result<isize, String> {
        Err("schema registry not configured".to_string())
    }
    fn get_schema_by_subject(
        &mut self,
        _subject: String,
        _version: isize,
    ) -> Result<Schema, String> {
        Err("schema registry not configured".to_string())
    }
    fn get_schema(&mut self, _schema_id: isize) -> Result<Schema, String> {
        Err("schema registry not configured".to_string())
    }
    fn delete_version(&mut self, _subject: String, _version: isize) -> Result<isize, String> {
        Err("schema registry not configured".to_string())
    }
    fn get_global_config(&mut self) -> SubjectConfig {
        SubjectConfig {
            compatibility: CompatibilityLevel::backward,
            alias: String::new(),
            normalize: false,
        }
    }
    fn set_global_config(&mut self, _config: SubjectConfig) {}
    fn get_compatibility(&mut self, _subject: String) -> CompatibilityLevel {
        CompatibilityLevel::backward
    }
    fn set_compatibility(&mut self, _subject: String, _level: CompatibilityLevel) {}
    fn test_compatibility(
        &mut self,
        _subject: String,
        _schema_str: String,
        _schema_type: SchemaType,
    ) -> Result<bool, String> {
        Err("schema registry not configured".to_string())
    }
}

struct NoopIcebergCatalog;

impl IcebergCatalog for NoopIcebergCatalog {
    fn create_table(
        &mut self,
        _identifier: IcebergTableIdentifier,
        _schema: IcebergSchema,
        _spec: IcebergPartitionSpec,
        _location: String,
    ) -> Result<IcebergMetadata, String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn load_table(
        &mut self,
        _identifier: IcebergTableIdentifier,
    ) -> Result<IcebergMetadata, String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn load_metadata_at(&mut self, _metadata_location: String) -> Result<IcebergMetadata, String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn update_table(
        &mut self,
        _identifier: IcebergTableIdentifier,
        _metadata: IcebergMetadata,
    ) -> Result<(), String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn drop_table(&mut self, _identifier: IcebergTableIdentifier) -> Result<(), String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn list_tables(
        &mut self,
        _namespace: Vec<String>,
    ) -> Result<Vec<IcebergTableIdentifier>, String> {
        Err("iceberg catalog not configured".to_string())
    }
    fn namespace_exists(&mut self, _namespace: Vec<String>) -> bool {
        false
    }
    fn create_namespace(&mut self, _namespace: Vec<String>) -> Result<(), String> {
        Err("iceberg catalog not configured".to_string())
    }
}

pub fn new_rest_server(
    config: RestServerConfig,
    storage: Box<dyn crate::service::port::StoragePort>,
    sse_handler: Box<dyn SSEHandlerPort>,
    ws_handler: Box<dyn WebSocketHandlerPort>,
) -> Box<RestServer> {
    let schema_api = crate::interface::rest::new_schema_api(Box::new(NoopSchemaRegistry));
    let iceberg_catalog_api = crate::interface::rest::new_iceberg_catalog_api(
        Box::new(NoopIcebergCatalog),
        String::new(),
        2,
    );
    Box::new(RestServer {
        config,
        storage,
        sse_handler,
        ws_handler,
        schema_api,
        iceberg_catalog_api,
        start_time: now_ms(),
        running: false,
        ready: false,
    })
}

pub fn default_rest_config() -> RestServerConfig {
    RestServerConfig {
        host: "0.0.0.0".to_string(),
        port: 8080,
        max_connections: 1000,
        static_dir: "./static".to_string(),
        sse_config: crate::domain::default_sse_config(),
        ws_config: crate::domain::default_ws_config(),
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn parse_query_string(query: String) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}
