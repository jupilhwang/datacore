// @generated from src/infra/protocol/kafka/handler_acl.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl DescribeAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl CreateAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl DeleteAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn handle_create_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn handle_delete_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        todo!()
    }
}

pub struct DescribeAclsRequest {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct DescribeAclsResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resources: Vec<DescribeAclsResource>,
}

pub struct DescribeAclsResource {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub acls: Vec<DescribeAclsAcl>,
}

pub struct DescribeAclsAcl {
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub fn parse_describe_acls_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DescribeAclsRequest, String> {
    todo!()
}

pub struct CreateAclsRequest {
    pub creations: Vec<CreateAclsCreation>,
}

pub struct CreateAclsCreation {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct CreateAclsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<CreateAclsResult>,
}

pub struct CreateAclsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn parse_create_acls_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<CreateAclsRequest, String> {
    todo!()
}

pub struct DeleteAclsRequest {
    pub filters: Vec<DeleteAclsFilter>,
}

pub struct DeleteAclsFilter {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct DeleteAclsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DeleteAclsResult>,
}

pub struct DeleteAclsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub matching_acls: Vec<DeleteAclsMatchingAcl>,
}

pub struct DeleteAclsMatchingAcl {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub fn parse_delete_acls_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DeleteAclsRequest, String> {
    todo!()
}
