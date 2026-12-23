// @generated from src/config/config_parse.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn parse_broker_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::BrokerConfig {
    todo!()
}

pub fn parse_rate_limit_config(doc: serde_json::Value) -> crate::config::RateLimitConfig {
    todo!()
}

pub fn parse_rest_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::RestConfig {
    todo!()
}

pub fn parse_grpc_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::GrpcGatewayConfig {
    todo!()
}

pub fn parse_s3_base_fields(
    src: crate::config::ConfigSource,
    doc: serde_json::Value,
) -> crate::config::S3StorageConfig {
    todo!()
}

pub fn apply_s3_endpoint_default(s3: crate::config::S3StorageConfig) {
    todo!()
}

pub fn parse_s3_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> Result<crate::config::S3StorageConfig, String> {
    todo!()
}

pub fn parse_iceberg_sub_config(s3: crate::config::S3StorageConfig, doc: serde_json::Value) {
    todo!()
}

pub fn parse_storage_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> Result<crate::config::StorageConfig, String> {
    todo!()
}

pub fn parse_schema_registry_config(doc: serde_json::Value) -> crate::config::SchemaRegistryConfig {
    todo!()
}

pub fn parse_observability_config(doc: serde_json::Value) -> crate::config::ObservabilityConfig {
    todo!()
}

pub fn parse_metrics_config(doc: serde_json::Value) -> crate::config::MetricsConfig {
    todo!()
}

pub fn parse_tracing_config(doc: serde_json::Value) -> crate::config::TracingConfig {
    todo!()
}
