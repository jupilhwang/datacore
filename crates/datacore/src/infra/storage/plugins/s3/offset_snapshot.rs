// Offset snapshot binary encoding/decoding with CRC.

use std::collections::HashMap;

fn now_ms_os() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub const offset_snapshot_magic: i64 = 56321;
pub const offset_snapshot_header_size: i64 = 22;
pub const offset_snapshot_min_size: i64 = 26;
pub const offset_entry_fixed_size: i64 = 28;
pub const offset_snapshot_crc_size: i64 = 4;

#[derive(Clone, Debug)]
pub struct OffsetEntry {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
    pub committed_at: i64,
}

#[derive(Clone, Debug)]
pub struct OffsetSnapshot {
    pub version: i32,
    pub broker_id: i32,
    pub timestamp: i64,
    pub offsets: HashMap<String, OffsetEntry>,
}

pub fn new_offset_snapshot(broker_id: i32) -> OffsetSnapshot {
    OffsetSnapshot {
        version: 1,
        broker_id,
        timestamp: now_ms_os(),
        offsets: HashMap::new(),
    }
}

pub fn calculate_snapshot_size(snapshot: OffsetSnapshot) -> isize {
    let mut size = 24isize;
    for (k, e) in &snapshot.offsets {
        size += 4 + k.len() as isize + 8 + 4 + 4 + e.metadata.len() as isize + 8;
    }
    size + 4
}

pub fn encode_snapshot_header(buf: Vec<u8>, snapshot: OffsetSnapshot) -> Vec<u8> {
    let mut out = buf;
    out.extend_from_slice(&(offset_snapshot_magic as i32).to_be_bytes());
    out.extend_from_slice(&snapshot.version.to_be_bytes());
    out.extend_from_slice(&snapshot.broker_id.to_be_bytes());
    out.extend_from_slice(&snapshot.timestamp.to_be_bytes());
    out.extend_from_slice(&(snapshot.offsets.len() as i32).to_be_bytes());
    out
}

pub fn parse_snapshot_composite_key(composite_key: String) -> (String, isize) {
    let idx = composite_key.rfind(':').unwrap_or(composite_key.len());
    let topic = composite_key[..idx].to_string();
    let partition = composite_key[idx + 1..].parse::<isize>().unwrap_or(0);
    (topic, partition)
}

pub fn encode_snapshot_entry(
    mut buf: Vec<u8>,
    composite_key: String,
    entry: OffsetEntry,
) -> Vec<u8> {
    buf.extend_from_slice(&(composite_key.len() as i32).to_be_bytes());
    buf.extend_from_slice(composite_key.as_bytes());
    buf.extend_from_slice(&entry.offset.to_be_bytes());
    buf.extend_from_slice(&entry.leader_epoch.to_be_bytes());
    buf.extend_from_slice(&(entry.metadata.len() as i32).to_be_bytes());
    buf.extend_from_slice(entry.metadata.as_bytes());
    buf.extend_from_slice(&entry.committed_at.to_be_bytes());
    buf
}

pub fn encode_offset_snapshot(snapshot: OffsetSnapshot) -> Vec<u8> {
    let mut buf = encode_snapshot_header(Vec::new(), snapshot.clone());
    let mut keys: Vec<&String> = snapshot.offsets.keys().collect();
    keys.sort();
    for k in keys {
        buf = encode_snapshot_entry(
            buf,
            k.clone(),
            OffsetEntry {
                offset: snapshot.offsets[k].offset,
                leader_epoch: snapshot.offsets[k].leader_epoch,
                metadata: snapshot.offsets[k].metadata.clone(),
                committed_at: snapshot.offsets[k].committed_at,
            },
        );
    }
    let crc = crate::common::crc32c::crc32c(buf.clone());
    buf.extend_from_slice(&(crc as i32).to_be_bytes());
    buf
}

pub fn verify_snapshot_crc(data: Vec<u8>) -> Result<(), String> {
    if data.len() < 4 {
        return Err("snapshot too short".to_string());
    }
    let stored = i32::from_be_bytes(data[data.len() - 4..].try_into().unwrap()) as u32;
    let computed = crate::common::crc32c::crc32c(data[..data.len() - 4].to_vec());
    if stored != computed {
        return Err("snapshot crc mismatch".to_string());
    }
    Ok(())
}

pub fn decode_snapshot_header(data: Vec<u8>) -> Result<(i32, i32, i64, i32, isize), String> {
    if data.len() < 24 {
        return Err("snapshot header too short".to_string());
    }
    let magic = i32::from_be_bytes(data[0..4].try_into().unwrap());
    if magic as i64 != offset_snapshot_magic {
        return Err("invalid snapshot magic".to_string());
    }
    let version = i32::from_be_bytes(data[4..8].try_into().unwrap());
    let broker_id = i32::from_be_bytes(data[8..12].try_into().unwrap());
    let timestamp = i64::from_be_bytes(data[12..20].try_into().unwrap());
    let count = i32::from_be_bytes(data[20..24].try_into().unwrap());
    Ok((version, broker_id, timestamp, count, 24))
}

pub fn read_length_prefixed_string(
    data: Vec<u8>,
    start_pos: isize,
    payload_len: isize,
    field_name: String,
) -> Result<(String, isize), String> {
    let pos = start_pos as usize;
    if pos + 4 > data.len() || pos + 4 > payload_len as usize {
        return Err(format!("truncated {}", field_name));
    }
    let len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    let start = pos + 4;
    if start + len > data.len() || start + len > payload_len as usize {
        return Err(format!("truncated {}", field_name));
    }
    Ok((
        String::from_utf8_lossy(&data[start..start + len]).to_string(),
        (start + len) as isize,
    ))
}

pub fn read_fixed_field_i32(
    data: Vec<u8>,
    pos: isize,
    payload_len: isize,
    field_name: String,
) -> Result<(i32, isize), String> {
    let p = pos as usize;
    if p + 4 > data.len() || p + 4 > payload_len as usize {
        return Err(format!("truncated {}", field_name));
    }
    Ok((
        i32::from_be_bytes(data[p..p + 4].try_into().unwrap()),
        (p + 4) as isize,
    ))
}

pub fn read_fixed_field_i64(
    data: Vec<u8>,
    pos: isize,
    payload_len: isize,
    field_name: String,
) -> Result<(i64, isize), String> {
    let p = pos as usize;
    if p + 8 > data.len() || p + 8 > payload_len as usize {
        return Err(format!("truncated {}", field_name));
    }
    Ok((
        i64::from_be_bytes(data[p..p + 8].try_into().unwrap()),
        (p + 8) as isize,
    ))
}

pub fn decode_snapshot_entry(
    data: Vec<u8>,
    start_pos: isize,
    payload_len: isize,
) -> Result<(String, OffsetEntry, isize), String> {
    let (key, pos) =
        read_length_prefixed_string(data.clone(), start_pos, payload_len, "key".to_string())?;
    let (offset, pos) = read_fixed_field_i64(data.clone(), pos, payload_len, "offset".to_string())?;
    let (leader_epoch, pos) =
        read_fixed_field_i32(data.clone(), pos, payload_len, "leader_epoch".to_string())?;
    let (metadata, pos) =
        read_length_prefixed_string(data.clone(), pos, payload_len, "metadata".to_string())?;
    let (committed_at, pos) =
        read_fixed_field_i64(data, pos, payload_len, "committed_at".to_string())?;
    Ok((
        key,
        OffsetEntry {
            offset,
            leader_epoch,
            metadata,
            committed_at,
        },
        pos,
    ))
}

pub fn decode_offset_snapshot(data: Vec<u8>) -> Result<OffsetSnapshot, String> {
    verify_snapshot_crc(data.clone())?;
    let payload_len = data.len() as isize - 4;
    let (version, broker_id, timestamp, count, mut pos) = decode_snapshot_header(data.clone())?;
    let mut offsets = HashMap::new();
    for _ in 0..count.max(0) {
        let (key, entry, next) = decode_snapshot_entry(data.clone(), pos, payload_len)?;
        offsets.insert(key, entry);
        pos = next;
    }
    Ok(OffsetSnapshot {
        version,
        broker_id,
        timestamp,
        offsets,
    })
}

pub fn try_decode_offset_data(data: Vec<u8>) -> Result<OffsetSnapshot, String> {
    decode_offset_snapshot(data)
}
