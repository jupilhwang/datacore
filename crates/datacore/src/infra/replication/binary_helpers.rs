// Binary helpers for the replication protocol.

use crate::domain::{ReplicationMessage, ReplicationType};

fn write_i16_into(buf: &mut Vec<u8>, val: i16) {
    buf.extend_from_slice(&val.to_be_bytes());
}
fn write_i32_into(buf: &mut Vec<u8>, val: i32) {
    buf.extend_from_slice(&val.to_be_bytes());
}
fn write_i64_into(buf: &mut Vec<u8>, val: i64) {
    buf.extend_from_slice(&val.to_be_bytes());
}
fn write_string_into(buf: &mut Vec<u8>, s: String) -> Result<(), String> {
    if s.len() > i16::MAX as usize {
        return Err("string too long".to_string());
    }
    write_i16_into(buf, s.len() as i16);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}
fn write_bytes_into(buf: &mut Vec<u8>, data: Vec<u8>) {
    write_i32_into(buf, data.len() as i32);
    buf.extend_from_slice(&data);
}

pub fn write_i16(mut buf: Vec<u8>, val: i16) {
    write_i16_into(&mut buf, val);
}

pub fn write_i32(mut buf: Vec<u8>, val: i32) {
    write_i32_into(&mut buf, val);
}

pub fn write_i64(mut buf: Vec<u8>, val: i64) {
    write_i64_into(&mut buf, val);
}

pub fn write_string(mut buf: Vec<u8>, s: String) -> Result<(), String> {
    write_string_into(&mut buf, s)
}

pub fn write_bytes(mut buf: Vec<u8>, data: Vec<u8>) {
    write_bytes_into(&mut buf, data);
}

pub fn read_i16(data: Vec<u8>, offset: isize) -> Result<i16, String> {
    if offset < 0 || offset as usize + 2 > data.len() {
        return Err("unexpected end of buffer".to_string());
    }
    let i = offset as usize;
    Ok(i16::from_be_bytes([data[i], data[i + 1]]))
}

pub fn read_i32(data: Vec<u8>, offset: isize) -> Result<i32, String> {
    if offset < 0 || offset as usize + 4 > data.len() {
        return Err("unexpected end of buffer".to_string());
    }
    let i = offset as usize;
    Ok(i32::from_be_bytes([
        data[i],
        data[i + 1],
        data[i + 2],
        data[i + 3],
    ]))
}

pub fn read_i64(data: Vec<u8>, offset: isize) -> Result<i64, String> {
    if offset < 0 || offset as usize + 8 > data.len() {
        return Err("unexpected end of buffer".to_string());
    }
    let i = offset as usize;
    Ok(i64::from_be_bytes([
        data[i],
        data[i + 1],
        data[i + 2],
        data[i + 3],
        data[i + 4],
        data[i + 5],
        data[i + 6],
        data[i + 7],
    ]))
}

pub fn read_string(data: Vec<u8>, offset: isize) -> Result<(String, isize), String> {
    let len = read_i16(data.clone(), offset)?;
    if len < 0 {
        return Ok((String::new(), offset + 2));
    }
    let start = offset as usize + 2;
    let end = start + len as usize;
    if end > data.len() {
        return Err("unexpected end of buffer".to_string());
    }
    Ok((
        String::from_utf8_lossy(&data[start..end]).to_string(),
        offset + 2 + len as isize,
    ))
}

pub fn read_bytes(data: Vec<u8>, offset: isize) -> Result<(Vec<u8>, isize), String> {
    let len = read_i32(data.clone(), offset)?;
    let start = offset as usize + 4;
    if len < 0 {
        return Ok((Vec::new(), offset + 4));
    }
    let end = start + len as usize;
    if end > data.len() {
        return Err("unexpected end of buffer".to_string());
    }
    Ok((data[start..end].to_vec(), offset + 4 + len as isize))
}

pub fn decode_msg_type(b: u8) -> Result<ReplicationType, String> {
    match b {
        0 => Ok(ReplicationType::replicate),
        1 => Ok(ReplicationType::replicate_ack),
        2 => Ok(ReplicationType::flush_ack),
        3 => Ok(ReplicationType::heartbeat),
        4 => Ok(ReplicationType::recover),
        other => Err(format!("unknown replication message type: {}", other)),
    }
}

pub fn decode_fields(data: Vec<u8>, start_pos: isize) -> Result<ReplicationMessage, String> {
    if start_pos < 0 || start_pos as usize >= data.len() {
        return Err("replication message too short".to_string());
    }
    let mut pos = start_pos;
    let msg_type = decode_msg_type(data[pos as usize])?;
    pos += 1;
    let (correlation_id, p) = read_string(data.clone(), pos)?;
    pos = p;
    let (sender_id, p) = read_string(data.clone(), pos)?;
    pos = p;
    let timestamp = read_i64(data.clone(), pos)?;
    pos += 8;
    let (topic, p) = read_string(data.clone(), pos)?;
    pos = p;
    let partition = read_i32(data.clone(), pos)?;
    pos += 4;
    let offset = read_i64(data.clone(), pos)?;
    pos += 8;
    let (records_data, p) = read_bytes(data.clone(), pos)?;
    pos = p;
    let success = if pos as usize >= data.len() {
        false
    } else {
        let b = data[pos as usize];
        pos += 1;
        b != 0
    };
    let (error_msg, _p) = if (pos as usize) < data.len() {
        read_string(data, pos)?
    } else {
        (String::new(), pos)
    };
    Ok(ReplicationMessage {
        msg_type,
        correlation_id,
        sender_id,
        timestamp,
        topic,
        partition,
        offset,
        records_data,
        success,
        error_msg,
    })
}

pub fn read_exact(mut conn: std::net::TcpStream, mut buf: Vec<u8>) -> Result<(), String> {
    use std::io::Read;
    conn.read_exact(&mut buf)
        .map_err(|e| format!("read_exact failed: {}", e))
}
