// HTTP SSE handler and response writer.

use crate::domain::{
    new_sse_connection, new_subscription, subscription_offset_from_str, SSEConnection, SSEEvent,
};
use crate::service::port::{SSEServicePort, SSEWriterPort, StoragePort, StreamingStats};
use std::collections::HashMap;
use std::io::Write;
use std::net::TcpStream;

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    let mut i = 0;
    while i < data.len() {
        let b0 = data[i] as u32;
        let b1 = if i + 1 < data.len() {
            data[i + 1] as u32
        } else {
            0
        };
        let b2 = if i + 2 < data.len() {
            data[i + 2] as u32
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if i + 1 < data.len() {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if i + 2 < data.len() {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
        i += 3;
    }
    out
}

impl SSEHandler {
    pub fn handle_sse_request(
        &mut self,
        request: SSERequest,
    ) -> Result<(isize, HashMap<String, String>, bool), String> {
        if request.topic.is_empty() {
            return Err("topic is required".to_string());
        }
        let partition = request.partition.unwrap_or(0);
        let offset_type = subscription_offset_from_str(request.offset_str.clone());
        let offset = request.offset_str.parse::<i64>().unwrap_or(0);
        let mut conn = new_sse_connection(request.client_ip.clone(), request.user_agent.clone());
        if !request.last_event_id.is_empty() {
            conn.last_event_id = request.last_event_id.clone();
        }
        let conn_id = self.sse_service.register_connection(conn)?;
        let sub = new_subscription(
            request.topic.clone(),
            Some(partition),
            offset_type,
            offset,
            request.group_id.clone(),
            request.client_id.clone(),
        );
        self.sse_service.subscribe(conn_id, sub)?;
        let mut headers = HashMap::new();
        headers.insert("Content-Type".to_string(), "text/event-stream".to_string());
        headers.insert("Cache-Control".to_string(), "no-cache".to_string());
        headers.insert("Connection".to_string(), "keep-alive".to_string());
        if let Some(origin) = resolve_cors_origin(self.allowed_origins.clone(), request.origin) {
            headers.insert("Access-Control-Allow-Origin".to_string(), origin);
        }
        self.metrics
            .record_request("sse".to_string(), 0, true, 0, 0);
        Ok((200, headers, true))
    }
    pub fn start_streaming(&mut self, conn_id: String, writer: SSEResponseWriter) {
        let _ = self.sse_service.set_writer(conn_id, Box::new(writer));
    }
    pub fn get_stats(&mut self) -> StreamingStats {
        self.sse_service.get_stats()
    }
    pub fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        self.sse_service.unregister_connection(conn_id)
    }
    pub fn get_connections(&mut self) -> Vec<SSEConnection> {
        self.sse_service.list_connections()
    }
}

impl SSEResponseWriter {
    pub fn write_event(&mut self, event: SSEEvent) -> Result<(), String> {
        if !self.alive {
            return Err("connection closed".to_string());
        }
        let data = event.encode();
        self.buffer.extend_from_slice(data.as_bytes());
        self.conn
            .write_all(data.as_bytes())
            .map_err(|e| format!("write failed: {}", e))
    }
    pub fn flush(&mut self) -> Result<(), String> {
        self.conn.flush().map_err(|e| e.to_string())
    }
    pub fn is_alive(&self) -> bool {
        self.alive
    }
    pub fn close(&mut self) -> Result<(), String> {
        self.alive = false;
        self.buffer.clear();
        let _ = self.conn.shutdown(std::net::Shutdown::Both);
        Ok(())
    }
}

impl SSEWriterPort for SSEResponseWriter {
    fn write_event(&mut self, event: SSEEvent) -> Result<(), String> {
        SSEResponseWriter::write_event(self, event)
    }
    fn flush(&mut self) -> Result<(), String> {
        SSEResponseWriter::flush(self)
    }
    fn is_alive(&mut self) -> bool {
        SSEResponseWriter::is_alive(self)
    }
    fn close(&mut self) -> Result<(), String> {
        SSEResponseWriter::close(self)
    }
}

pub const sse_poll_interval: i64 = 10000000;

pub struct SSEHandler {
    pub config: crate::domain::SSEConfig,
    pub allowed_origins: Vec<String>,
    pub sse_service: Box<dyn SSEServicePort>,
    pub storage: Box<dyn StoragePort>,
    pub metrics: Box<crate::infra::observability::ProtocolMetrics>,
}

pub fn new_sse_handler(
    sse_service: Box<dyn SSEServicePort>,
    storage: Box<dyn StoragePort>,
    config: crate::domain::SSEConfig,
) -> Box<SSEHandler> {
    Box::new(SSEHandler {
        config,
        allowed_origins: vec!["*".to_string()],
        sse_service,
        storage,
        metrics: crate::infra::observability::protocol_metrics::new_protocol_metrics(),
    })
}

pub struct SSERequest {
    pub topic: String,
    pub partition: Option<i32>,
    pub offset_str: String,
    pub group_id: Option<String>,
    pub client_id: String,
    pub client_ip: String,
    pub user_agent: String,
    pub last_event_id: String,
    pub origin: String,
}

pub fn parse_sse_request(
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    client_ip: String,
) -> Result<SSERequest, String> {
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
        .ok_or_else(|| "topic is required".to_string())?;
    if topic.is_empty() {
        return Err("topic is required".to_string());
    }
    let partition = query.get("partition").and_then(|s| s.parse::<i32>().ok());
    let offset_str = query
        .get("offset")
        .cloned()
        .unwrap_or_else(|| "latest".to_string());
    let group_id = query
        .get("group_id")
        .or_else(|| query.get("group"))
        .cloned();
    let client_id = query.get("client_id").cloned().unwrap_or_default();
    let user_agent = headers
        .get("user-agent")
        .or_else(|| headers.get("User-Agent"))
        .cloned()
        .unwrap_or_default();
    let last_event_id = headers
        .get("last-event-id")
        .or_else(|| headers.get("Last-Event-ID"))
        .cloned()
        .unwrap_or_default();
    let origin = headers
        .get("origin")
        .or_else(|| headers.get("Origin"))
        .cloned()
        .unwrap_or_default();
    Ok(SSERequest {
        topic,
        partition,
        offset_str,
        group_id,
        client_id,
        client_ip,
        user_agent,
        last_event_id,
        origin,
    })
}

pub struct SSEResponseWriter {
    pub conn: TcpStream,
    pub alive: bool,
    pub buffer: Vec<u8>,
}

pub fn new_sse_response_writer(mut conn: TcpStream) -> Box<SSEResponseWriter> {
    let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
    let alive = conn.write_all(headers.as_bytes()).is_ok();
    let _ = conn.flush();
    Box::new(SSEResponseWriter {
        conn,
        alive,
        buffer: Vec::new(),
    })
}

pub fn resolve_cors_origin(allowed_origins: Vec<String>, request_origin: String) -> Option<String> {
    if allowed_origins.is_empty() {
        return None;
    }
    if allowed_origins.iter().any(|o| o == "*") {
        return Some("*".to_string());
    }
    if allowed_origins.contains(&request_origin) {
        return Some(request_origin);
    }
    None
}

impl crate::interface::rest::SSEHandlerPort for SSEHandler {
    fn handle_sse_request(
        &mut self,
        request: serde_json::Value,
        query: HashMap<String, String>,
        _arg2: bool,
    ) {
        let topic = request
            .get("topic")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let partition = request
            .get("partition")
            .and_then(|v| v.as_i64())
            .map(|n| n as i32);
        let offset_str = request
            .get("offset")
            .and_then(|v| v.as_str())
            .unwrap_or("latest")
            .to_string();
        let group_id = request
            .get("group_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let req = SSERequest {
            topic,
            partition,
            offset_str,
            group_id,
            client_id: query.get("client_id").cloned().unwrap_or_default(),
            client_ip: request
                .get("client_ip")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            user_agent: String::new(),
            last_event_id: String::new(),
            origin: String::new(),
        };
        let _ = SSEHandler::handle_sse_request(self, req);
    }
    fn start_streaming(&mut self, conn_id: String, writer: SSEResponseWriter) {
        SSEHandler::start_streaming(self, conn_id, writer);
    }
    fn get_stats(&mut self) -> StreamingStats {
        SSEHandler::get_stats(self)
    }
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        SSEHandler::unregister_connection(self, conn_id)
    }
}

#[allow(dead_code)]
fn _use_base64() -> String {
    base64_encode(b"")
}
