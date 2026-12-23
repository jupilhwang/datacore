// Binary replication protocol framing.

use crate::domain::{ReplicationMessage, ReplicationType};
use crate::infra::replication::binary_helpers::{decode_fields, read_bytes, read_i32};
use std::io::{Read, Write};

fn msg_type_to_u8(t: ReplicationType) -> u8 {
    match t {
        ReplicationType::replicate => 0,
        ReplicationType::replicate_ack => 1,
        ReplicationType::flush_ack => 2,
        ReplicationType::heartbeat => 3,
        ReplicationType::recover => 4,
    }
}

fn write_string(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as i16).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

impl BinaryProtocol {
    pub fn encode(&self, msg: ReplicationMessage) -> Result<Vec<u8>, String> {
        let mut buf = Vec::new();
        buf.push(msg_type_to_u8(msg.msg_type));
        write_string(&mut buf, &msg.correlation_id);
        write_string(&mut buf, &msg.sender_id);
        buf.extend_from_slice(&msg.timestamp.to_be_bytes());
        write_string(&mut buf, &msg.topic);
        buf.extend_from_slice(&msg.partition.to_be_bytes());
        buf.extend_from_slice(&msg.offset.to_be_bytes());
        buf.extend_from_slice(&(msg.records_data.len() as i32).to_be_bytes());
        buf.extend_from_slice(&msg.records_data);
        buf.push(if msg.success { 1 } else { 0 });
        write_string(&mut buf, &msg.error_msg);
        if buf.len() as i64 > max_binary_payload_size {
            return Err("replication payload too large".to_string());
        }
        Ok(buf)
    }

    pub fn decode(&self, data: Vec<u8>) -> Result<ReplicationMessage, String> {
        decode_fields(data, 0)
    }

    pub fn read_message(
        &self,
        mut conn: std::net::TcpStream,
        timeout_ms: i64,
    ) -> Result<ReplicationMessage, String> {
        if timeout_ms > 0 {
            let _ =
                conn.set_read_timeout(Some(std::time::Duration::from_millis(timeout_ms as u64)));
        }
        let mut len_buf = [0u8; 4];
        conn.read_exact(&mut len_buf)
            .map_err(|e| format!("read frame length failed: {}", e))?;
        let len = i32::from_be_bytes(len_buf);
        if len < 0 || len as i64 > max_binary_payload_size {
            return Err("invalid replication frame length".to_string());
        }
        let mut payload = vec![0u8; len as usize];
        conn.read_exact(&mut payload)
            .map_err(|e| format!("read frame payload failed: {}", e))?;
        self.decode(payload)
    }

    pub fn write_message(
        &self,
        mut conn: std::net::TcpStream,
        msg: ReplicationMessage,
    ) -> Result<(), String> {
        let payload = self.encode(msg)?;
        conn.write_all(&(payload.len() as i32).to_be_bytes())
            .map_err(|e| format!("write frame length failed: {}", e))?;
        conn.write_all(&payload)
            .map_err(|e| format!("write frame payload failed: {}", e))?;
        conn.flush().map_err(|e| e.to_string())
    }
}

pub const binary_protocol_version: i64 = 1;

pub const binary_min_frame_size: i64 = 6;

pub const max_binary_payload_size: i64 = 10485760;

pub struct BinaryProtocol {}

pub fn calc_payload_size(msg: ReplicationMessage) -> isize {
    let mut size = 1isize;
    size += 2 + msg.correlation_id.len() as isize;
    size += 2 + msg.sender_id.len() as isize;
    size += 8;
    size += 2 + msg.topic.len() as isize;
    size += 4 + 8;
    size += 4 + msg.records_data.len() as isize;
    size += 1;
    size += 2 + msg.error_msg.len() as isize;
    size
}

#[allow(dead_code)]
fn _unused(
    _: fn(Vec<u8>, isize) -> Result<i32, String>,
    _: fn(Vec<u8>, isize) -> Result<(Vec<u8>, isize), String>,
) {
    let _ = read_i32;
    let _ = read_bytes;
}
