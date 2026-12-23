// HTTP WebSocket upgrade and frame handling.

use crate::domain::{
    new_ws_connection, websocket_action_from_str, WebSocketConnection, WebSocketMessage,
};
use crate::service::port::{StoragePort, WebSocketServicePort, WebSocketServiceStats};
use std::collections::HashMap;
use std::io::{Read, Write};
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

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for i in 0..80 {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(w[i]);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for i in 0..5 {
        out[i * 4..i * 4 + 4].copy_from_slice(&h[i].to_be_bytes());
    }
    out
}

impl WebSocketHandler {
    pub fn handle_upgrade(
        &mut self,
        mut conn: TcpStream,
        headers: HashMap<String, String>,
        client_ip: String,
    ) -> Result<String, String> {
        let key = headers
            .get("sec-websocket-key")
            .or_else(|| headers.get("Sec-WebSocket-Key"))
            .cloned()
            .ok_or_else(|| "missing Sec-WebSocket-Key".to_string())?;
        let upgrade = headers
            .get("upgrade")
            .or_else(|| headers.get("Upgrade"))
            .map(|s| s.to_lowercase())
            .unwrap_or_default();
        if upgrade != "websocket" {
            return Err("upgrade header must be websocket".to_string());
        }
        let accept = generate_accept_key(key);
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
            accept
        );
        conn.write_all(response.as_bytes())
            .map_err(|e| format!("write upgrade response failed: {}", e))?;
        let _ = conn.flush();
        let user_agent = headers
            .get("user-agent")
            .or_else(|| headers.get("User-Agent"))
            .cloned()
            .unwrap_or_default();
        let conn_obj = new_ws_connection(client_ip, user_agent);
        let conn_id = self.ws_service.register_connection(conn_obj)?;
        self.metrics
            .record_request("websocket".to_string(), 0, true, 0, 0);
        Ok(conn_id)
    }
    pub fn start_connection(&mut self, conn_id: String, conn: TcpStream) {
        self.receiver_loop(conn_id, conn);
    }
    pub fn receiver_loop(&mut self, conn_id: String, mut conn: TcpStream) {
        loop {
            match self.read_frame(&mut conn) {
                Ok(frame) => match frame.opcode {
                    WebSocketOpcode::text => {
                        self.handle_text_message(conn_id.clone(), frame.payload);
                    }
                    WebSocketOpcode::binary => {
                        self.handle_binary_message(conn_id.clone(), frame.payload);
                    }
                    WebSocketOpcode::ping => {
                        if let Ok(c) = conn.try_clone() {
                            let _ = self.send_pong(c, frame.payload);
                        }
                    }
                    WebSocketOpcode::pong => {
                        self.handle_pong(conn_id.clone());
                    }
                    WebSocketOpcode::close => {
                        self.handle_close(conn_id.clone(), conn, frame.payload);
                        break;
                    }
                    WebSocketOpcode::continuation => {}
                },
                Err(_) => {
                    let _ = self.ws_service.unregister_connection(conn_id.clone());
                    break;
                }
            }
        }
    }
    pub fn dispatch_message(&mut self, conn_id: String, opcode: WebSocketOpcode, payload: Vec<u8>) {
        match opcode {
            WebSocketOpcode::text => self.handle_text_message(conn_id, payload),
            WebSocketOpcode::binary => self.handle_binary_message(conn_id, payload),
            WebSocketOpcode::pong => self.handle_pong(conn_id),
            _ => {}
        }
    }
    pub fn close_with_protocol_error(&mut self, conn_id: String, conn: TcpStream, reason: String) {
        let _ = self.send_close(conn, 1002, reason);
        let _ = self.ws_service.unregister_connection(conn_id);
    }
    pub fn sender_loop(
        &mut self,
        _conn_id: String,
        _conn: TcpStream,
        _recv_chan: std::sync::mpsc::Sender<String>,
    ) {
    }
    pub fn poll_loop(&mut self, _conn_id: String) {
        self.ws_service.poll_and_send();
    }
    pub fn read_frame(&mut self, conn: &mut TcpStream) -> Result<WebSocketFrame, String> {
        let mut head = [0u8; 2];
        conn.read_exact(&mut head)
            .map_err(|e| format!("read frame header failed: {}", e))?;
        let fin = head[0] & 0x80 != 0;
        let opcode = websocket_opcode_from_u8(head[0] & 0x0f)?;
        let masked = head[1] & 0x80 != 0;
        let mut len = (head[1] & 0x7f) as u64;
        if len == 126 {
            let mut b = [0u8; 2];
            conn.read_exact(&mut b).map_err(|e| e.to_string())?;
            len = u16::from_be_bytes(b) as u64;
        } else if len == 127 {
            let mut b = [0u8; 8];
            conn.read_exact(&mut b).map_err(|e| e.to_string())?;
            len = u64::from_be_bytes(b);
        }
        if len > self.config.max_message_size.max(0) as u64 {
            return Err("frame too large".to_string());
        }
        let mut mask = [0u8; 4];
        if masked {
            conn.read_exact(&mut mask).map_err(|e| e.to_string())?;
        }
        let mut payload = vec![0u8; len as usize];
        conn.read_exact(&mut payload).map_err(|e| e.to_string())?;
        if masked {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i % 4];
            }
        }
        Ok(WebSocketFrame {
            fin,
            opcode,
            masked,
            payload,
        })
    }
    pub fn send_text_frame(&mut self, conn: TcpStream, message: String) -> Result<(), String> {
        self.send_frame(conn, WebSocketOpcode::text, message.into_bytes())
    }
    pub fn send_pong(&mut self, conn: TcpStream, payload: Vec<u8>) -> Result<(), String> {
        self.send_frame(conn, WebSocketOpcode::pong, payload)
    }
    pub fn send_close(&mut self, conn: TcpStream, code: u16, reason: String) -> Result<(), String> {
        let mut payload = code.to_be_bytes().to_vec();
        payload.extend_from_slice(reason.as_bytes());
        self.send_frame(conn, WebSocketOpcode::close, payload)
    }
    pub fn send_frame(
        &mut self,
        mut conn: TcpStream,
        opcode: WebSocketOpcode,
        payload: Vec<u8>,
    ) -> Result<(), String> {
        let mut frame = Vec::with_capacity(10 + payload.len());
        frame.push(0x80 | (opcode as u8));
        if payload.len() < 126 {
            frame.push(payload.len() as u8);
        } else if payload.len() <= 65535 {
            frame.push(126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        frame.extend_from_slice(&payload);
        conn.write_all(&frame)
            .map_err(|e| format!("write frame failed: {}", e))?;
        conn.flush().map_err(|e| e.to_string())
    }
    pub fn handle_text_message(&mut self, conn_id: String, payload: Vec<u8>) {
        let text = String::from_utf8_lossy(&payload).to_string();
        if let Ok(msg) = parse_ws_message(text) {
            if let Ok(resp) = self.ws_service.handle_message(conn_id.clone(), msg) {
                let _ = self.ws_service.send_message(conn_id, resp);
            }
        }
    }
    pub fn handle_binary_message(&mut self, conn_id: String, payload: Vec<u8>) {
        self.handle_text_message(conn_id, payload);
    }
    pub fn handle_pong(&mut self, _conn_id: String) {}
    pub fn handle_close(&mut self, conn_id: String, conn: TcpStream, _payload: Vec<u8>) {
        let _ = self.send_close(conn, 1000, String::new());
        let _ = self.ws_service.unregister_connection(conn_id);
    }
    pub fn get_stats(&mut self) -> WebSocketServiceStats {
        self.ws_service.get_stats()
    }
    pub fn get_connections(&mut self) -> Vec<WebSocketConnection> {
        self.ws_service.list_connections()
    }
}

pub const ws_large_payload_threshold: i64 = 65536;

pub const ws_send_poll_interval: i64 = 50000000;

pub struct WebSocketHandler {
    pub config: crate::domain::WebSocketConfig,
    pub ws_service: Box<dyn WebSocketServicePort>,
    pub storage: Box<dyn StoragePort>,
    pub metrics: Box<crate::infra::observability::ProtocolMetrics>,
}

pub fn new_websocket_handler(
    ws_service: Box<dyn WebSocketServicePort>,
    storage: Box<dyn StoragePort>,
    config: crate::domain::WebSocketConfig,
) -> Box<WebSocketHandler> {
    Box::new(WebSocketHandler {
        config,
        ws_service,
        storage,
        metrics: crate::infra::observability::protocol_metrics::new_protocol_metrics(),
    })
}

pub fn generate_accept_key(key: String) -> String {
    let mut input = key.into_bytes();
    input.extend_from_slice(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64_encode(&sha1(&input))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebSocketOpcode {
    continuation = 0,
    text = 1,
    binary = 2,
    close = 8,
    ping = 9,
    pong = 10,
}

pub fn websocket_opcode_from_u8(val: u8) -> Result<WebSocketOpcode, String> {
    match val {
        0 => Ok(WebSocketOpcode::continuation),
        1 => Ok(WebSocketOpcode::text),
        2 => Ok(WebSocketOpcode::binary),
        8 => Ok(WebSocketOpcode::close),
        9 => Ok(WebSocketOpcode::ping),
        10 => Ok(WebSocketOpcode::pong),
        _ => Err(format!("unknown websocket opcode: {}", val)),
    }
}

pub struct WebSocketFrame {
    pub fin: bool,
    pub opcode: WebSocketOpcode,
    pub masked: bool,
    pub payload: Vec<u8>,
}

pub struct WsMessageJson {
    pub action: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub offset: Option<String>,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: HashMap<String, String>,
    pub group_id: Option<String>,
}

pub fn parse_ws_message(json_str: String) -> Result<WebSocketMessage, String> {
    let v: serde_json::Value =
        serde_json::from_str(&json_str).map_err(|e| format!("invalid websocket message: {}", e))?;
    let obj = v
        .as_object()
        .ok_or_else(|| "message must be object".to_string())?;
    let mut headers = HashMap::new();
    if let Some(h) = obj.get("headers").and_then(|x| x.as_object()) {
        for (k, val) in h {
            headers.insert(k.clone(), val.as_str().unwrap_or("").to_string());
        }
    }
    let raw = WsMessageJson {
        action: obj
            .get("action")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        topic: obj
            .get("topic")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        partition: obj
            .get("partition")
            .and_then(|x| x.as_i64())
            .map(|n| n as i32),
        offset: obj.get("offset").map(|x| {
            x.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| x.to_string())
        }),
        key: obj.get("key").and_then(|x| x.as_str()).map(str::to_string),
        value: obj
            .get("value")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        headers,
        group_id: obj
            .get("group_id")
            .and_then(|x| x.as_str())
            .map(str::to_string),
    };
    ws_message_from_json(raw)
}

pub fn ws_message_from_json(raw: WsMessageJson) -> Result<WebSocketMessage, String> {
    let action = websocket_action_from_str(raw.action.clone())
        .ok_or_else(|| format!("unknown websocket action: {}", raw.action))?;
    Ok(WebSocketMessage {
        action,
        topic: raw.topic,
        partition: raw.partition,
        offset: raw.offset,
        key: raw.key,
        value: raw.value,
        headers: raw.headers,
        group_id: raw.group_id,
    })
}

impl crate::interface::rest::WebSocketHandlerPort for WebSocketHandler {
    fn handle_upgrade(
        &mut self,
        conn: TcpStream,
        headers: HashMap<String, String>,
        client_ip: String,
    ) -> Result<String, String> {
        WebSocketHandler::handle_upgrade(self, conn, headers, client_ip)
    }
    fn start_connection(&mut self, conn_id: String, conn: TcpStream) {
        WebSocketHandler::start_connection(self, conn_id, conn);
    }
    fn get_stats(&mut self) -> WebSocketServiceStats {
        WebSocketHandler::get_stats(self)
    }
}
