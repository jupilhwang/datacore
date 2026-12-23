// @generated from src/infra/protocol/kafka/handler_topic.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl CreateTopicsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl DeleteTopicsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_create_topics(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn handle_delete_topics(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn process_create_topics(
        &mut self,
        req: CreateTopicsRequest,
        version: i16,
    ) -> Result<CreateTopicsResponse, String> {
        todo!()
    }
    pub fn process_delete_topics(
        &mut self,
        req: DeleteTopicsRequest,
        version: i16,
    ) -> Result<DeleteTopicsResponse, String> {
        todo!()
    }
}

pub struct CreateTopicsRequest {
    pub topics: Vec<CreateTopicsRequestTopic>,
    pub timeout_ms: i32,
    pub validate_only: bool,
}

pub struct CreateTopicsRequestTopic {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub configs: std::collections::HashMap<String, String>,
}

pub fn parse_create_topics_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<CreateTopicsRequest, String> {
    todo!()
}

pub struct DeleteTopicsRequest {
    pub topics: Vec<DeleteTopicsRequestTopic>,
    pub timeout_ms: i32,
}

pub struct DeleteTopicsRequestTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
}

pub fn parse_delete_topics_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DeleteTopicsRequest, String> {
    todo!()
}

pub struct CreateTopicsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<CreateTopicsResponseTopic>,
}

pub struct CreateTopicsResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub num_partitions: i32,
    pub replication_factor: i16,
}

pub struct DeleteTopicsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<DeleteTopicsResponseTopic>,
}

pub struct DeleteTopicsResponseTopic {
    pub name: String,
    pub topic_id: Vec<u8>,
    pub error_code: i16,
    pub error_message: Option<String>,
}
