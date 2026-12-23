// @generated from src/domain/grpc.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl GrpcRecord {
    pub fn encode(&self) -> Vec<u8> {
        todo!()
    }
    pub fn to_domain_record(&self) -> crate::domain::Record {
        todo!()
    }
}

pub struct GrpcProduceRequest {
    pub topic: String,
    pub partition: Option<i32>,
    pub records: Vec<GrpcRecord>,
}

pub struct GrpcRecord {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
    pub timestamp: i64,
}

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
    todo!()
}

pub fn new_grpc_produce_error(
    topic: String,
    partition: i32,
    code: i32,
    msg: String,
) -> GrpcProduceResponse {
    todo!()
}

pub struct GrpcConsumeRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub max_records: isize,
    pub max_bytes: isize,
    pub group_id: Option<String>,
}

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
    todo!()
}

pub fn new_grpc_consume_error(
    topic: String,
    partition: i32,
    code: i32,
    msg: String,
) -> GrpcConsumeResponse {
    todo!()
}

pub struct GrpcStreamRequest {
    pub request_type: GrpcStreamRequestType,
    pub produce: Option<GrpcProduceRequest>,
    pub consume: Option<GrpcConsumeRequest>,
    pub commit: Option<GrpcCommitRequest>,
    pub ack: Option<GrpcAckRequest>,
}

pub enum GrpcStreamRequestType {
    produce,
    subscribe,
    commit,
    ack,
    ping,
}

pub fn grpc_stream_request_type_from_int(i: isize) -> GrpcStreamRequestType {
    todo!()
}

pub struct GrpcCommitRequest {
    pub group_id: String,
    pub offsets: Vec<GrpcPartitionOffset>,
}

pub struct GrpcPartitionOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub metadata: String,
}

pub struct GrpcAckRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

pub struct GrpcStreamResponse {
    pub response_type: GrpcStreamResponseType,
    pub produce: Option<GrpcProduceResponse>,
    pub message: Option<GrpcMessageResponse>,
    pub commit: Option<GrpcCommitResponse>,
    pub error: Option<GrpcErrorResponse>,
    pub pong: Option<GrpcPongResponse>,
}

pub enum GrpcStreamResponseType {
    produce_ack,
    message,
    commit_ack,
    error,
    pong,
}

pub struct GrpcMessageResponse {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
}

pub struct GrpcCommitResponse {
    pub success: bool,
    pub message: String,
}

pub struct GrpcErrorResponse {
    pub code: i32,
    pub message: String,
}

pub struct GrpcPongResponse {
    pub timestamp: i64,
}

pub enum GrpcConnectionState {
    connecting,
    ready,
    streaming,
    closing,
    closed,
}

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

pub enum GrpcStreamType {
    unary,
    server_streaming,
    client_streaming,
    bidirectional,
}

pub fn new_grpc_connection(client_ip: String, stream_type: GrpcStreamType) -> GrpcConnection {
    todo!()
}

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
    todo!()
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
    todo!()
}

pub fn decode_grpc_record(data: Vec<u8>) -> Result<GrpcRecord, String> {
    todo!()
}

pub fn grpc_record_from_domain(r: Box<crate::domain::Record>) -> GrpcRecord {
    todo!()
}

pub fn grpc_write_i16_be(buf: Vec<u8>, val: i16) {
    todo!()
}

pub fn grpc_write_i32_be(buf: Vec<u8>, val: i32) {
    todo!()
}

pub fn grpc_write_i64_be(buf: Vec<u8>, val: i64) {
    todo!()
}

pub fn grpc_read_i16_be(data: Vec<u8>) -> Result<i16, String> {
    todo!()
}

pub fn grpc_read_i32_be(data: Vec<u8>) -> Result<i32, String> {
    todo!()
}

pub fn grpc_read_i64_be(data: Vec<u8>) -> Result<i64, String> {
    todo!()
}
