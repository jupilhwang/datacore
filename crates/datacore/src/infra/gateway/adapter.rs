// @generated from src/infra/gateway/adapter.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl GatewayAdapter {
    pub fn handle_request(&mut self, req: GatewayRequest) -> GatewayResponse {
        todo!()
    }
    pub fn handle_produce(&mut self, req: GatewayRequest) -> GatewayResponse {
        todo!()
    }
    pub fn handle_consume(&mut self, req: GatewayRequest) -> GatewayResponse {
        todo!()
    }
    pub fn handle_commit(&mut self, req: GatewayRequest) -> GatewayResponse {
        todo!()
    }
}

impl ProtocolType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl GatewayAction {
    pub fn str(&self) -> String {
        todo!()
    }
}

pub enum ProtocolType {
    grpc,
    sse,
    websocket,
}

pub struct GatewayRequest {
    pub protocol: ProtocolType,
    pub action: GatewayAction,
    pub topic: String,
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub group_id: Option<String>,
    pub client_id: String,
    pub records: Vec<GatewayRecord>,
    pub max_records: isize,
    pub max_bytes: isize,
}

pub enum GatewayAction {
    produce,
    consume,
    commit,
}

pub struct GatewayRecord {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: std::collections::HashMap<String, Vec<u8>>,
    pub timestamp: i64,
}

pub struct GatewayResponse {
    pub action: GatewayAction,
    pub topic: String,
    pub partition: i32,
    pub base_offset: i64,
    pub records: Vec<GatewayRecord>,
    pub hwm: i64,
    pub next_offset: i64,
    pub error_code: i32,
    pub error_msg: String,
}

pub struct GatewayAdapter {
    pub storage: Box<dyn crate::service::port::StoragePort>,
}

pub fn new_gateway_adapter(storage: Box<dyn crate::service::port::StoragePort>) -> GatewayAdapter {
    todo!()
}
