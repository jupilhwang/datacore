// @generated from src/infra/protocol/kafka/handler_api_versions.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ApiVersionsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_api_versions(&self, version: i16) -> Vec<u8> {
        todo!()
    }
}

pub struct ApiVersionsRequest {
    pub client_software_name: String,
    pub client_software_version: String,
}

pub struct ApiVersionsResponse {
    pub error_code: i16,
    pub api_versions: Vec<ApiVersionsResponseKey>,
    pub throttle_time_ms: i32,
    pub supported_features: Vec<ApiVersionsSupportedFeature>,
    pub finalized_features_epoch: i64,
    pub finalized_features: Vec<ApiVersionsFinalizedFeature>,
    pub zk_migration_ready: bool,
}

pub struct ApiVersionsResponseKey {
    pub api_key: i16,
    pub min_version: i16,
    pub max_version: i16,
}

pub struct ApiVersionsSupportedFeature {
    pub name: String,
    pub min_version: i16,
    pub max_version: i16,
}

pub struct ApiVersionsFinalizedFeature {
    pub name: String,
    pub max_version_level: i16,
    pub min_version_level: i16,
}

pub fn parse_api_versions_request(
    reader: crate::infra::protocol::kafka::BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ApiVersionsRequest, String> {
    todo!()
}

pub fn new_api_versions_response() -> ApiVersionsResponse {
    todo!()
}
