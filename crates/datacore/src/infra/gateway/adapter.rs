// Gateway protocol adapter (gRPC/SSE/WebSocket -> storage).

use crate::domain::{ControlRecordType, Record};

impl GatewayAdapter {
    pub fn handle_request(&mut self, req: GatewayRequest) -> GatewayResponse {
        match req.action {
            GatewayAction::produce => self.handle_produce(req),
            GatewayAction::consume => self.handle_consume(req),
            GatewayAction::commit => self.handle_commit(req),
        }
    }
    pub fn handle_produce(&mut self, req: GatewayRequest) -> GatewayResponse {
        let partition = req.partition.unwrap_or(0);
        let records: Vec<Record> = req
            .records
            .iter()
            .map(|r| Record {
                key: r.key.clone(),
                value: r.value.clone(),
                headers: r.headers.clone(),
                timestamp: r.timestamp,
                compression_type: 0,
                is_control_record: false,
                control_type: ControlRecordType::none,
                producer_id: -1,
                producer_epoch: -1,
            })
            .collect();
        let count = records.len();
        match self
            .storage
            .append(req.topic.clone(), partition as isize, records, -1)
        {
            Ok(res) => GatewayResponse {
                action: GatewayAction::produce,
                topic: req.topic,
                partition,
                base_offset: res.base_offset,
                records: Vec::new(),
                hwm: res.base_offset + count as i64,
                next_offset: res.base_offset + count as i64,
                error_code: 0,
                error_msg: String::new(),
            },
            Err(e) => GatewayResponse {
                action: GatewayAction::produce,
                topic: req.topic,
                partition,
                base_offset: -1,
                records: Vec::new(),
                hwm: 0,
                next_offset: 0,
                error_code: crate::domain::grpc_error_unknown as i32,
                error_msg: e,
            },
        }
    }
    pub fn handle_consume(&mut self, req: GatewayRequest) -> GatewayResponse {
        let partition = req.partition.unwrap_or(0);
        let offset = req.offset.unwrap_or(0);
        let max_bytes = if req.max_bytes > 0 {
            req.max_bytes
        } else {
            1024 * 1024
        };
        match self
            .storage
            .fetch(req.topic.clone(), partition as isize, offset, max_bytes)
        {
            Ok(fetch) => {
                let limit = if req.max_records > 0 {
                    req.max_records as usize
                } else {
                    fetch.records.len()
                };
                let records: Vec<GatewayRecord> = fetch
                    .records
                    .iter()
                    .take(limit)
                    .map(|r| GatewayRecord {
                        key: r.key.clone(),
                        value: r.value.clone(),
                        headers: r.headers.clone(),
                        timestamp: r.timestamp,
                    })
                    .collect();
                let next = if records.is_empty() {
                    offset
                } else {
                    fetch.first_offset + records.len() as i64
                };
                GatewayResponse {
                    action: GatewayAction::consume,
                    topic: req.topic,
                    partition,
                    base_offset: fetch.first_offset,
                    records,
                    hwm: fetch.high_watermark,
                    next_offset: next,
                    error_code: 0,
                    error_msg: String::new(),
                }
            }
            Err(e) => GatewayResponse {
                action: GatewayAction::consume,
                topic: req.topic,
                partition,
                base_offset: -1,
                records: Vec::new(),
                hwm: 0,
                next_offset: offset,
                error_code: crate::domain::grpc_error_unknown_topic as i32,
                error_msg: e,
            },
        }
    }
    pub fn handle_commit(&mut self, req: GatewayRequest) -> GatewayResponse {
        let partition = req.partition.unwrap_or(0);
        let Some(group_id) = req.group_id.clone() else {
            return GatewayResponse {
                action: GatewayAction::commit,
                topic: req.topic,
                partition,
                base_offset: -1,
                records: Vec::new(),
                hwm: 0,
                next_offset: req.offset.unwrap_or(0),
                error_code: crate::domain::grpc_error_invalid_message as i32,
                error_msg: "group_id is required".to_string(),
            };
        };
        let offset = req.offset.unwrap_or(0);
        let po = crate::domain::PartitionOffset {
            topic: req.topic.clone(),
            partition: partition as isize,
            offset,
            leader_epoch: -1,
            metadata: String::new(),
        };
        match self.storage.commit_offsets(group_id, vec![po]) {
            Ok(()) => GatewayResponse {
                action: GatewayAction::commit,
                topic: req.topic,
                partition,
                base_offset: -1,
                records: Vec::new(),
                hwm: 0,
                next_offset: offset,
                error_code: 0,
                error_msg: String::new(),
            },
            Err(e) => GatewayResponse {
                action: GatewayAction::commit,
                topic: req.topic,
                partition,
                base_offset: -1,
                records: Vec::new(),
                hwm: 0,
                next_offset: offset,
                error_code: crate::domain::grpc_error_unknown as i32,
                error_msg: e,
            },
        }
    }
}

impl ProtocolType {
    pub fn str(&self) -> String {
        match self {
            ProtocolType::grpc => "grpc",
            ProtocolType::sse => "sse",
            ProtocolType::websocket => "websocket",
        }
        .to_string()
    }
}

impl GatewayAction {
    pub fn str(&self) -> String {
        match self {
            GatewayAction::produce => "produce",
            GatewayAction::consume => "consume",
            GatewayAction::commit => "commit",
        }
        .to_string()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    GatewayAdapter { storage }
}
