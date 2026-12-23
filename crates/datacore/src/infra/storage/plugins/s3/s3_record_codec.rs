// Binary codec for records stored in S3 segments.

use crate::infra::storage::plugins::s3::RecordIndex;
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct StoredRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: HashMap<String, Vec<u8>>,
    pub compression_type: u8,
}

fn encode_one(rec: &StoredRecord) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&rec.offset.to_be_bytes());
    buf.extend_from_slice(&rec.timestamp.to_be_bytes());
    buf.push(rec.compression_type);
    buf.extend_from_slice(&(rec.key.len() as i32).to_be_bytes());
    buf.extend_from_slice(&rec.key);
    buf.extend_from_slice(&(rec.value.len() as i32).to_be_bytes());
    buf.extend_from_slice(&rec.value);
    buf.extend_from_slice(&(rec.headers.len() as i32).to_be_bytes());
    for (k, v) in &rec.headers {
        buf.extend_from_slice(&(k.len() as i32).to_be_bytes());
        buf.extend_from_slice(k.as_bytes());
        buf.extend_from_slice(&(v.len() as i32).to_be_bytes());
        buf.extend_from_slice(v);
    }
    buf
}

pub fn encode_stored_records(records: Vec<StoredRecord>) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(records.len() as i32).to_be_bytes());
    for rec in &records {
        let body = encode_one(rec);
        out.extend_from_slice(&(body.len() as i32).to_be_bytes());
        out.extend_from_slice(&body);
    }
    out
}

pub fn encode_stored_records_with_index(records: Vec<StoredRecord>) -> (Vec<u8>, Vec<RecordIndex>) {
    let mut out = Vec::new();
    out.extend_from_slice(&(records.len() as i32).to_be_bytes());
    let mut index = Vec::new();
    for rec in &records {
        let body = encode_one(rec);
        index.push(RecordIndex {
            offset: rec.offset,
            byte_position: out.len() as i64,
        });
        out.extend_from_slice(&(body.len() as i32).to_be_bytes());
        out.extend_from_slice(&body);
    }
    (out, index)
}

fn read_i32(data: &[u8], pos: &mut usize) -> Option<i32> {
    if *pos + 4 > data.len() {
        return None;
    }
    let v = i32::from_be_bytes(data[*pos..*pos + 4].try_into().ok()?);
    *pos += 4;
    Some(v)
}
fn read_i64(data: &[u8], pos: &mut usize) -> Option<i64> {
    if *pos + 8 > data.len() {
        return None;
    }
    let v = i64::from_be_bytes(data[*pos..*pos + 8].try_into().ok()?);
    *pos += 8;
    Some(v)
}
fn read_bytes(data: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    let len = read_i32(data, pos)?;
    if len < 0 || *pos + len as usize > data.len() {
        return None;
    }
    let v = data[*pos..*pos + len as usize].to_vec();
    *pos += len as usize;
    Some(v)
}

fn decode_one(data: &[u8], start: usize) -> Option<(StoredRecord, usize)> {
    let mut pos = start;
    let offset = read_i64(data, &mut pos)?;
    let timestamp = read_i64(data, &mut pos)?;
    if pos >= data.len() {
        return None;
    }
    let compression_type = data[pos];
    pos += 1;
    let key = read_bytes(data, &mut pos)?;
    let value = read_bytes(data, &mut pos)?;
    let header_count = read_i32(data, &mut pos)?.max(0);
    let mut headers = HashMap::new();
    for _ in 0..header_count {
        let hk = String::from_utf8_lossy(&read_bytes(data, &mut pos)?).to_string();
        let hv = read_bytes(data, &mut pos)?;
        headers.insert(hk, hv);
    }
    Some((
        StoredRecord {
            offset,
            timestamp,
            key,
            value,
            headers,
            compression_type,
        },
        pos,
    ))
}

pub fn decode_single_record(data: Vec<u8>, start_pos: isize) -> (StoredRecord, isize) {
    let start = start_pos.max(0) as usize;
    if let Some((rec, pos)) = decode_one(&data, start) {
        (rec, pos as isize)
    } else {
        (
            StoredRecord {
                offset: 0,
                timestamp: 0,
                key: Vec::new(),
                value: Vec::new(),
                headers: HashMap::new(),
                compression_type: 0,
            },
            start as isize,
        )
    }
}

pub fn decode_record_headers(data: Vec<u8>, start_pos: isize) -> (HashMap<String, Vec<u8>>, isize) {
    let start = start_pos.max(0) as usize;
    let mut pos = start;
    let mut headers = HashMap::new();
    if let Some(count) = read_i32(&data, &mut pos) {
        for _ in 0..count.max(0) {
            let Some(k) = read_bytes(&data, &mut pos) else {
                break;
            };
            let Some(v) = read_bytes(&data, &mut pos) else {
                break;
            };
            headers.insert(String::from_utf8_lossy(&k).to_string(), v);
        }
    }
    (headers, pos as isize)
}

pub fn decode_stored_records(data: Vec<u8>) -> Vec<StoredRecord> {
    let mut pos = 0usize;
    let Some(count) = read_i32(&data, &mut pos) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for _ in 0..count.max(0) {
        let Some(len) = read_i32(&data, &mut pos) else {
            break;
        };
        if len < 0 || pos + len as usize > data.len() {
            break;
        }
        if let Some((rec, _)) = decode_one(&data, pos) {
            out.push(rec);
        }
        pos += len as usize;
    }
    out
}
