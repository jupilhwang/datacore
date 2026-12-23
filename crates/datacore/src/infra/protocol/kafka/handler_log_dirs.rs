// @generated from src/infra/protocol/kafka/handler_log_dirs.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl DescribeLogDirsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_log_dirs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn process_describe_log_dirs(
        &mut self,
        req: DescribeLogDirsRequest,
        version: i16,
    ) -> Result<DescribeLogDirsResponse, String> {
        todo!()
    }
    pub fn handle_alter_replica_log_dirs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        todo!()
    }
}

impl AlterReplicaLogDirsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

pub struct DescribeLogDirsRequest {
    pub topics: Option<Vec<DescribeLogDirsTopic>>,
}

pub struct DescribeLogDirsTopic {
    pub topic: String,
    pub partitions: Vec<i32>,
}

pub struct DescribeLogDirsResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub results: Vec<DescribeLogDirsResult>,
}

pub struct DescribeLogDirsResult {
    pub error_code: i16,
    pub log_dir: String,
    pub topics: Vec<DescribeLogDirsTopicResult>,
    pub total_bytes: i64,
    pub usable_bytes: i64,
}

pub struct DescribeLogDirsTopicResult {
    pub name: String,
    pub partitions: Vec<DescribeLogDirsPartitionResult>,
}

pub struct DescribeLogDirsPartitionResult {
    pub partition_index: i32,
    pub partition_size: i64,
    pub offset_lag: i64,
    pub is_future_key: bool,
}

pub fn parse_describe_log_dirs_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DescribeLogDirsRequest, String> {
    todo!()
}

pub const virtual_log_dir: &'static str = "/var/kafka-logs";

pub struct AlterReplicaLogDirsRequest {
    pub dirs: Vec<AlterReplicaLogDir>,
}

pub struct AlterReplicaLogDir {
    pub path: String,
    pub topics: Vec<AlterReplicaLogDirTopic>,
}

pub struct AlterReplicaLogDirTopic {
    pub name: String,
    pub partitions: Vec<i32>,
}

pub struct AlterReplicaLogDirsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<AlterReplicaLogDirTopicResult>,
}

pub struct AlterReplicaLogDirTopicResult {
    pub topic_name: String,
    pub partitions: Vec<AlterReplicaLogDirPartitionResult>,
}

pub struct AlterReplicaLogDirPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
}

pub fn parse_alter_replica_log_dirs_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<AlterReplicaLogDirsRequest, String> {
    todo!()
}
