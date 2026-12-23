// @generated from src/infra/protocol/kafka/handler_list_offsets.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ListOffsetsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn process_list_offsets(
        &mut self,
        req: ListOffsetsRequest,
        version: i16,
    ) -> Result<ListOffsetsResponse, String> {
        todo!()
    }
    pub fn handle_list_offsets(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
}

pub struct ListOffsetsRequest {
    pub replica_id: i32,
    pub isolation_level: i8,
    pub topics: Vec<ListOffsetsRequestTopic>,
}

pub struct ListOffsetsRequestTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsRequestPartition>,
}

pub struct ListOffsetsRequestPartition {
    pub partition_index: i32,
    pub timestamp: i64,
}

pub struct ListOffsetsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<ListOffsetsResponseTopic>,
}

pub struct ListOffsetsResponseTopic {
    pub name: String,
    pub partitions: Vec<ListOffsetsResponsePartition>,
}

pub struct ListOffsetsResponsePartition {
    pub partition_index: i32,
    pub error_code: i16,
    pub timestamp: i64,
    pub offset: i64,
    pub leader_epoch: i32,
}

pub fn parse_list_offsets_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ListOffsetsRequest, String> {
    todo!()
}
