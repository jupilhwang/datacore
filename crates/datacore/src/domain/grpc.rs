// DataCore Rust implementation.

impl GrpcRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64 + self.key.len() + self.value.len());
        buf.extend_from_slice(&(self.key.len() as i32).to_be_bytes());
        buf.extend_from_slice(&self.key);
        buf.extend_from_slice(&(self.value.len() as i32).to_be_bytes());
        buf.extend_from_slice(&self.value);
        buf.extend_from_slice(&self.timestamp.to_be_bytes());
        buf.extend_from_slice(&(self.headers.len() as i32).to_be_bytes());
        for (k, v) in &self.headers {
            buf.extend_from_slice(&(k.len() as i16).to_be_bytes());
            buf.extend_from_slice(k.as_bytes());
            buf.extend_from_slice(&(v.len() as i16).to_be_bytes());
            buf.extend_from_slice(v);
        }
        buf
    }
    pub fn to_domain_record(&self) -> crate::domain::Record {
        crate::domain::Record {
            key: self.key.clone(),
            value: self.value.clone(),
            headers: self.headers.clone(),
            timestamp: if self.timestamp > 0 {
                self.timestamp
            } else {
                now_millis()
            },
            compression_type: 0,
            is_control_record: false,
            control_type: crate::domain::ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        }
    }
}

#[derive(Clone, Debug)]
pub struct GrpcProduceRequest {
    pub topic: String,
    pub partition: Option<i32>,
    pub records: Vec<GrpcRecord>,
}

#[derive(Clone, Debug)]
pub struct GrpcRecord {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
    pub timestamp: i64,
}

#[derive(Clone, Debug)]
pub struct GrpcProduceResponse {
    pub topic: String,
    pub partition: i32,
    pub base_offset: i64,
    pub record_count: isize,
    pub timestamp: i64,
    pub error_code: i32,
    pub error_msg: String,
}

pub fn new_grpc_produce_response(
    topic: String,
    partition: i32,
    base_offset: i64,
    count: isize,
) -> GrpcProduceResponse {
    GrpcProduceResponse {
        topic,
        partition,
        base_offset,
        record_count: count,
        timestamp: now_millis(),
        error_code: 0,
        error_msg: String::new(),
    }
}

pub fn new_grpc_produce_error(
    topic: String,
    partition: i32,
    code: i32,
    msg: String,
) -> GrpcProduceResponse {
    GrpcProduceResponse {
        topic,
        partition,
        base_offset: -1,
        record_count: 0,
        timestamp: now_millis(),
        error_code: code,
        error_msg: msg,
    }
}

#[derive(Clone, Debug)]
pub struct GrpcConsumeRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub max_records: isize,
    pub max_bytes: isize,
    pub group_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct GrpcConsumeResponse {
    pub topic: String,
    pub partition: i32,
    pub records: Vec<GrpcRecord>,
    pub high_watermark: i64,
    pub next_offset: i64,
    pub error_code: i32,
    pub error_msg: String,
}

pub fn new_grpc_consume_response(
    topic: String,
    partition: i32,
    records: Vec<GrpcRecord>,
    hwm: i64,
    next: i64,
) -> GrpcConsumeResponse {
    GrpcConsumeResponse {
        topic,
        partition,
        records,
        high_watermark: hwm,
        next_offset: next,
        error_code: 0,
        error_msg: String::new(),
    }
}

pub fn new_grpc_consume_error(
    topic: String,
    partition: i32,
    code: i32,
    msg: String,
) -> GrpcConsumeResponse {
    GrpcConsumeResponse {
        topic,
        partition,
        records: Vec::new(),
        high_watermark: 0,
        next_offset: 0,
        error_code: code,
        error_msg: msg,
    }
}

#[derive(Clone, Debug)]
pub struct GrpcStreamRequest {
    pub request_type: GrpcStreamRequestType,
    pub produce: Option<GrpcProduceRequest>,
    pub consume: Option<GrpcConsumeRequest>,
    pub commit: Option<GrpcCommitRequest>,
    pub ack: Option<GrpcAckRequest>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcStreamRequestType {
    produce,
    subscribe,
    commit,
    ack,
    ping,
}

pub fn grpc_stream_request_type_from_int(i: isize) -> GrpcStreamRequestType {
    match i {
        0 => GrpcStreamRequestType::produce,
        1 => GrpcStreamRequestType::subscribe,
        2 => GrpcStreamRequestType::commit,
        3 => GrpcStreamRequestType::ack,
        _ => GrpcStreamRequestType::ping,
    }
}

#[derive(Clone, Debug)]
pub struct GrpcCommitRequest {
    pub group_id: String,
    pub offsets: Vec<GrpcPartitionOffset>,
}

#[derive(Clone, Debug)]
pub struct GrpcPartitionOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub metadata: String,
}

#[derive(Clone, Debug)]
pub struct GrpcAckRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

#[derive(Clone, Debug)]
pub struct GrpcStreamResponse {
    pub response_type: GrpcStreamResponseType,
    pub produce: Option<GrpcProduceResponse>,
    pub message: Option<GrpcMessageResponse>,
    pub commit: Option<GrpcCommitResponse>,
    pub error: Option<GrpcErrorResponse>,
    pub pong: Option<GrpcPongResponse>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcStreamResponseType {
    produce_ack,
    message,
    commit_ack,
    error,
    pong,
}

#[derive(Clone, Debug)]
pub struct GrpcMessageResponse {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct GrpcCommitResponse {
    pub success: bool,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct GrpcErrorResponse {
    pub code: i32,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct GrpcPongResponse {
    pub timestamp: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcConnectionState {
    connecting,
    ready,
    streaming,
    closing,
    closed,
}

#[derive(Clone, Debug)]
pub struct GrpcConnection {
    pub id: String,
    pub client_ip: String,
    pub created_at: i64,
    pub state: GrpcConnectionState,
    pub subscriptions: Vec<crate::domain::Subscription>,
    pub requests_recv: i64,
    pub responses_sent: i64,
    pub bytes_recv: i64,
    pub bytes_sent: i64,
    pub last_activity: i64,
    pub stream_type: GrpcStreamType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcStreamType {
    unary,
    server_streaming,
    client_streaming,
    bidirectional,
}

pub fn new_grpc_connection(client_ip: String, stream_type: GrpcStreamType) -> GrpcConnection {
    let now = now_millis();
    GrpcConnection {
        id: format!("grpc-{}", now_nanos()),
        client_ip,
        created_at: now,
        state: GrpcConnectionState::connecting,
        subscriptions: Vec::new(),
        requests_recv: 0,
        responses_sent: 0,
        bytes_recv: 0,
        bytes_sent: 0,
        last_activity: now,
        stream_type,
    }
}

#[derive(Clone, Debug)]
pub struct GrpcConfig {
    pub port: isize,
    pub max_connections: isize,
    pub max_message_size: isize,
    pub max_concurrent_streams: isize,
    pub keepalive_time_ms: isize,
    pub keepalive_timeout_ms: isize,
    pub connection_timeout_ms: isize,
    pub max_batch_size: isize,
    pub enable_reflection: bool,
}

pub fn default_grpc_config() -> GrpcConfig {
    GrpcConfig {
        port: 9093,
        max_connections: 10000,
        max_message_size: 4194304,
        max_concurrent_streams: 100,
        keepalive_time_ms: 30000,
        keepalive_timeout_ms: 10000,
        connection_timeout_ms: 300000,
        max_batch_size: 1000,
        enable_reflection: true,
    }
}

pub const grpc_error_none: i64 = 0;

pub const grpc_error_unknown: i64 = (-1);

pub const grpc_error_offset_out_of_range: i64 = 1;

pub const grpc_error_invalid_message: i64 = 2;

pub const grpc_error_unknown_topic: i64 = 3;

pub const grpc_error_invalid_partition: i64 = 4;

pub const grpc_error_leader_not_available: i64 = 5;

pub const grpc_error_not_leader_for_partition: i64 = 6;

pub const grpc_error_request_timed_out: i64 = 7;

pub const grpc_error_message_too_large: i64 = 10;

pub const grpc_error_group_coordinator_not_available: i64 = 15;

pub const grpc_error_not_coordinator: i64 = 16;

pub const grpc_error_invalid_topic: i64 = 17;

pub const grpc_error_record_list_too_large: i64 = 18;

pub const grpc_error_group_auth_failed: i64 = 30;

pub const grpc_error_invalid_session_timeout: i64 = 26;

pub fn grpc_error_message(code: i32) -> String {
    match code as i64 {
        grpc_error_none => "No error",
        grpc_error_offset_out_of_range => "Offset out of range",
        grpc_error_invalid_message => "Invalid message",
        grpc_error_unknown_topic => "Unknown topic",
        grpc_error_invalid_partition => "Invalid partition",
        grpc_error_leader_not_available => "Leader not available",
        grpc_error_not_leader_for_partition => "Not leader for partition",
        grpc_error_request_timed_out => "Request timed out",
        grpc_error_message_too_large => "Message too large",
        grpc_error_group_coordinator_not_available => "Group coordinator not available",
        grpc_error_not_coordinator => "Not coordinator",
        grpc_error_invalid_topic => "Invalid topic",
        grpc_error_record_list_too_large => "Record list too large",
        grpc_error_group_auth_failed => "Group authorization failed",
        grpc_error_invalid_session_timeout => "Invalid session timeout",
        _ => "Unknown error",
    }
    .to_string()
}

pub fn decode_grpc_record(data: Vec<u8>) -> Result<GrpcRecord, String> {
    if data.len() < 20 {
        return Err("Data too short for GrpcRecord".to_string());
    }
    let mut pos = 0usize;
    let key_len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    if pos + key_len > data.len() {
        return Err("Invalid key length".to_string());
    }
    let key = data[pos..pos + key_len].to_vec();
    pos += key_len;
    if pos + 4 > data.len() {
        return Err("Data too short for value length".to_string());
    }
    let val_len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    if pos + val_len > data.len() {
        return Err("Invalid value length".to_string());
    }
    let value = data[pos..pos + val_len].to_vec();
    pos += val_len;
    if pos + 8 > data.len() {
        return Err("Data too short for timestamp".to_string());
    }
    let timestamp = i64::from_be_bytes(data[pos..pos + 8].try_into().unwrap());
    pos += 8;
    if pos + 4 > data.len() {
        return Err("Data too short for header count".to_string());
    }
    let header_count = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut headers = std::collections::HashMap::new();
    for _ in 0..header_count {
        if pos + 2 > data.len() {
            return Err("Data too short for header key length".to_string());
        }
        let hk_len = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if pos + hk_len > data.len() {
            return Err("Invalid header key length".to_string());
        }
        let hk = String::from_utf8_lossy(&data[pos..pos + hk_len]).into_owned();
        pos += hk_len;
        if pos + 2 > data.len() {
            return Err("Data too short for header value length".to_string());
        }
        let hv_len = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if pos + hv_len > data.len() {
            return Err("Invalid header value length".to_string());
        }
        let hv = data[pos..pos + hv_len].to_vec();
        pos += hv_len;
        headers.insert(hk, hv);
    }
    Ok(GrpcRecord {
        key,
        value,
        timestamp,
        headers,
    })
}

pub fn grpc_record_from_domain(r: Box<crate::domain::Record>) -> GrpcRecord {
    GrpcRecord {
        key: r.key,
        value: r.value,
        headers: r.headers,
        timestamp: r.timestamp,
    }
}

pub fn grpc_write_i16_be(buf: &mut Vec<u8>, val: i16) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn grpc_write_i32_be(buf: &mut Vec<u8>, val: i32) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn grpc_write_i64_be(buf: &mut Vec<u8>, val: i64) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn grpc_read_i16_be(data: Vec<u8>) -> Result<i16, String> {
    if data.len() < 2 {
        return Err(format!(
            "insufficient data: need 2 bytes, have {}",
            data.len()
        ));
    }
    Ok(i16::from_be_bytes([data[0], data[1]]))
}

pub fn grpc_read_i32_be(data: Vec<u8>) -> Result<i32, String> {
    if data.len() < 4 {
        return Err(format!(
            "insufficient data: need 4 bytes, have {}",
            data.len()
        ));
    }
    Ok(i32::from_be_bytes([data[0], data[1], data[2], data[3]]))
}

pub fn grpc_read_i64_be(data: Vec<u8>) -> Result<i64, String> {
    if data.len() < 8 {
        return Err(format!(
            "insufficient data: need 8 bytes, have {}",
            data.len()
        ));
    }
    Ok(i64::from_be_bytes([
        data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
    ]))
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}
