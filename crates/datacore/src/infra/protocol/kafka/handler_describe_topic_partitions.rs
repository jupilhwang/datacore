// @generated from src/infra/protocol/kafka/handler_describe_topic_partitions.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl DescribeTopicPartitionsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_topic_partitions(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn process_describe_topic_partitions(
        &mut self,
        req: DescribeTopicPartitionsRequest,
        version: i16,
    ) -> Result<DescribeTopicPartitionsResponse, String> {
        todo!()
    }
}

pub struct DescribeTopicPartitionsRequest {
    pub topics: Vec<DescribeTopicPartitionsTopicReq>,
    pub response_partition_limit: i32,
    pub cursor: Option<DescribeTopicPartitionsCursor>,
}

pub struct DescribeTopicPartitionsTopicReq {
    pub name: String,
}

pub struct DescribeTopicPartitionsCursor {
    pub topic_name: String,
    pub partition_index: i32,
}

pub struct DescribeTopicPartitionsResponse {
    pub throttle_time_ms: i32,
    pub topics: Vec<DescribeTopicPartitionsTopicResp>,
    pub next_cursor: Option<DescribeTopicPartitionsCursor>,
}

pub struct DescribeTopicPartitionsTopicResp {
    pub error_code: i16,
    pub name: Option<String>,
    pub topic_id: Vec<u8>,
    pub is_internal: bool,
    pub partitions: Vec<DescribeTopicPartitionsPartition>,
    pub topic_authorized_operations: i32,
}

pub struct DescribeTopicPartitionsPartition {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
    pub eligible_leader_replicas: Option<Vec<i32>>,
    pub last_known_elr: Option<Vec<i32>>,
    pub offline_replicas: Vec<i32>,
}

pub fn parse_describe_topic_partitions_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
) -> Result<DescribeTopicPartitionsRequest, String> {
    todo!()
}
