// JSON replication wire protocol.

use crate::domain::{ReplicationMessage, ReplicationType};
use serde_json::{json, Value};
use std::io::{Read, Write};

fn msg_type_to_str(t: ReplicationType) -> &'static str {
    match t {
        ReplicationType::replicate => "REPLICATE",
        ReplicationType::replicate_ack => "REPLICATE_ACK",
        ReplicationType::flush_ack => "FLUSH_ACK",
        ReplicationType::heartbeat => "HEARTBEAT",
        ReplicationType::recover => "RECOVER",
    }
}

fn str_to_msg_type(s: &str) -> Result<ReplicationType, String> {
    match s.to_uppercase().as_str() {
        "REPLICATE" => Ok(ReplicationType::replicate),
        "REPLICATE_ACK" => Ok(ReplicationType::replicate_ack),
        "FLUSH_ACK" => Ok(ReplicationType::flush_ack),
        "HEARTBEAT" => Ok(ReplicationType::heartbeat),
        "RECOVER" => Ok(ReplicationType::recover),
        other => Err(format!("unknown replication message type: {}", other)),
    }
}

fn records_from_value(v: Option<&Value>) -> Vec<u8> {
    match v {
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|n| n.as_u64().map(|x| x as u8))
            .collect(),
        Some(Value::String(s)) => {
            if let Some(hex) = s.strip_prefix("\\x") {
                crate::infra::replication::binary_helpers::read_bytes(
                    [vec![0, 0, 0, 0], Vec::new()].concat(),
                    0,
                )
                .map(|_| ())
                .ok();
                parse_hex(hex)
            } else if s.len() % 2 == 0 && s.chars().all(|c| c.is_ascii_hexdigit()) {
                parse_hex(s)
            } else {
                s.as_bytes().to_vec()
            }
        }
        _ => Vec::new(),
    }
}

fn parse_hex(s: &str) -> Vec<u8> {
    let chars: Vec<char> = s.chars().filter(|c| c.is_ascii_hexdigit()).collect();
    chars
        .chunks(2)
        .filter(|c| c.len() == 2)
        .filter_map(|c| u8::from_str_radix(&c.iter().collect::<String>(), 16).ok())
        .collect()
}

fn to_hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{:02x}", b)).collect()
}

impl Protocol {
    pub fn encode(&self, msg: ReplicationMessage) -> Result<Vec<u8>, String> {
        Ok(serialize_replication_message(msg).into_bytes())
    }

    pub fn decode(&self, data: Vec<u8>) -> Result<ReplicationMessage, String> {
        let s = String::from_utf8_lossy(&data).to_string();
        parse_message(s)
    }

    pub fn read_message(
        &self,
        mut conn: std::net::TcpStream,
    ) -> Result<ReplicationMessage, String> {
        let mut len_buf = [0u8; 4];
        conn.read_exact(&mut len_buf)
            .map_err(|e| format!("read frame length failed: {}", e))?;
        let len = i32::from_be_bytes(len_buf);
        if len < 0 || len > 10 * 1024 * 1024 {
            return Err("invalid replication message length".to_string());
        }
        let mut payload = vec![0u8; len as usize];
        conn.read_exact(&mut payload)
            .map_err(|e| format!("read frame failed: {}", e))?;
        self.decode(payload)
    }

    pub fn decode_payload(&self, data: Vec<u8>) -> Result<ReplicationMessage, String> {
        self.decode(data)
    }

    pub fn write_message(
        &self,
        mut conn: std::net::TcpStream,
        msg: ReplicationMessage,
    ) -> Result<(), String> {
        let payload = self.encode(msg)?;
        conn.write_all(&(payload.len() as i32).to_be_bytes())
            .map_err(|e| e.to_string())?;
        conn.write_all(&payload).map_err(|e| e.to_string())?;
        conn.flush().map_err(|e| e.to_string())
    }
}

pub struct Protocol {}

pub struct WireMessage {
    pub msg_type: String,
    pub correlation_id: String,
    pub sender_id: String,
    pub timestamp: String,
    pub topic: String,
    pub partition: String,
    pub offset: String,
    pub success: String,
    pub error_msg: String,
}

pub fn parse_message(json_str: String) -> Result<ReplicationMessage, String> {
    let v: Value =
        serde_json::from_str(&json_str).map_err(|e| format!("invalid replication JSON: {}", e))?;
    let msg_type_str = v
        .get("msg_type")
        .or_else(|| v.get("type"))
        .and_then(|x| x.as_str())
        .unwrap_or("REPLICATE");
    let msg_type = str_to_msg_type(msg_type_str)?;
    let str_field = |key: &str| -> String {
        v.get(key)
            .map(|x| {
                x.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| x.to_string())
            })
            .unwrap_or_default()
    };
    let timestamp = v
        .get("timestamp")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0);
    let partition = v
        .get("partition")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0) as i32;
    let offset = v
        .get("offset")
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0);
    let success = match v.get("success") {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s == "true" || s == "1",
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => false,
    };
    Ok(ReplicationMessage {
        msg_type,
        correlation_id: str_field("correlation_id"),
        sender_id: str_field("sender_id"),
        timestamp,
        topic: str_field("topic"),
        partition,
        offset,
        records_data: records_from_value(v.get("records_data")),
        success,
        error_msg: str_field("error_msg"),
    })
}

pub fn serialize_replication_message(msg: ReplicationMessage) -> String {
    json!({
        "msg_type": msg_type_to_str(msg.msg_type),
        "correlation_id": msg.correlation_id,
        "sender_id": msg.sender_id,
        "timestamp": msg.timestamp,
        "topic": msg.topic,
        "partition": msg.partition,
        "offset": msg.offset,
        "records_data": to_hex(&msg.records_data),
        "success": msg.success,
        "error_msg": msg.error_msg,
    })
    .to_string()
}
