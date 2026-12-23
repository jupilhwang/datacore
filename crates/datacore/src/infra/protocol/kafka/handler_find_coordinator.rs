// FindCoordinator request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl FindCoordinatorResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::find_coordinator, version);
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if version >= 4 {
            if flexible {
                w.write_compact_array_len(self.coordinators.len() as isize);
            } else {
                w.write_array_len(self.coordinators.len() as isize);
            }
            for c in &self.coordinators {
                if flexible {
                    w.write_compact_string(c.key.clone());
                } else {
                    w.write_string(c.key.clone());
                }
                w.write_i32(c.node_id);
                if flexible {
                    w.write_compact_string(c.host.clone());
                } else {
                    w.write_string(c.host.clone());
                }
                w.write_i32(c.port);
                w.write_i16(c.error_code);
                if flexible {
                    w.write_compact_nullable_string(c.error_message.clone());
                } else {
                    w.write_nullable_string(c.error_message.clone());
                }
                if flexible {
                    w.write_tagged_fields();
                }
            }
        } else {
            w.write_i16(self.error_code);
            if version >= 1 {
                w.write_nullable_string(self.error_message.clone());
            }
            w.write_i32(self.node_id);
            if flexible {
                w.write_compact_string(self.host.clone());
            } else {
                w.write_string(self.host.clone());
            }
            w.write_i32(self.port);
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_find_coordinator(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::find_coordinator, version);
        let req = parse_find_coordinator_request(new_reader(body), version, flexible)?;
        Ok(self.process_find_coordinator(req, version)?.encode(version))
    }
    pub fn compute_coordinator_broker(
        &mut self,
        _key: String,
        _key_type: i8,
    ) -> (i32, String, i32) {
        if let Some(reg) = self.broker_registry.as_mut() {
            if let Ok(list) = reg.list_active_brokers() {
                if let Some(b) = list.first() {
                    return (b.broker_id, b.host.clone(), b.port);
                }
            }
        }
        (self.broker_id, self.host.clone(), self.broker_port)
    }
    pub fn process_find_coordinator(
        &mut self,
        req: FindCoordinatorRequest,
        _version: i16,
    ) -> Result<FindCoordinatorResponse, String> {
        let keys: Vec<String> = if req.coordinator_keys.is_empty() {
            vec![req.key.clone()]
        } else {
            req.coordinator_keys.clone()
        };
        let mut coordinators = Vec::new();
        for key in keys {
            let (node_id, host, port) = self.compute_coordinator_broker(key.clone(), req.key_type);
            coordinators.push(FindCoordinatorResponseNode {
                key,
                node_id,
                host,
                port,
                error_code: 0,
                error_message: None,
            });
        }
        let first = coordinators.first().cloned();
        Ok(FindCoordinatorResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            node_id: first.as_ref().map(|c| c.node_id).unwrap_or(-1),
            host: first.as_ref().map(|c| c.host.clone()).unwrap_or_default(),
            port: first.as_ref().map(|c| c.port).unwrap_or(0),
            coordinators,
        })
    }
}

#[derive(Clone)]
pub enum CoordinatorKeyType {
    group = 0,
    transaction = 1,
    share = 2,
}

pub struct FindCoordinatorRequest {
    pub key: String,
    pub key_type: i8,
    pub coordinator_keys: Vec<String>,
}

pub struct FindCoordinatorResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub coordinators: Vec<FindCoordinatorResponseNode>,
}

#[derive(Clone)]
pub struct FindCoordinatorResponseNode {
    pub key: String,
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn parse_find_coordinator_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<FindCoordinatorRequest, String> {
    let key = reader.read_flex_string(is_flexible)?;
    let key_type = if version >= 1 { reader.read_i8()? } else { 0 };
    let mut coordinator_keys = Vec::new();
    if version >= 4 {
        let count = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..count {
            coordinator_keys.push(reader.read_flex_string(is_flexible)?);
        }
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(FindCoordinatorRequest {
        key,
        key_type,
        coordinator_keys,
    })
}

pub fn coordinator_key_type_str(key_type: i8) -> String {
    match key_type {
        0 => "group".to_string(),
        1 => "transaction".to_string(),
        2 => "share".to_string(),
        _ => "unknown".to_string(),
    }
}
