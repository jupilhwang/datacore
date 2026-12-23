// JSON/TOML document parsing into configuration structs.

use crate::config::config_types::*;
use serde_json::Value;

fn nested<'a>(doc: &'a Value, section: &str, key: &str) -> Option<&'a Value> {
    if let Some(v) = doc.get(format!("{}.{}", section, key)) {
        return Some(v);
    }
    let mut cur = doc;
    for part in section.split('.') {
        cur = cur.get(part)?;
    }
    cur.get(key)
}

fn s_val(doc: &Value, section: &str, key: &str) -> Option<String> {
    nested(doc, section, key)?.as_str().map(str::to_string)
}
fn i_val(doc: &Value, section: &str, key: &str) -> Option<i64> {
    nested(doc, section, key)?.as_i64()
}
fn b_val(doc: &Value, section: &str, key: &str) -> Option<bool> {
    nested(doc, section, key)?.as_bool()
}
fn f_val(doc: &Value, section: &str, key: &str) -> Option<f64> {
    let v = nested(doc, section, key)?;
    v.as_f64().or_else(|| v.as_i64().map(|n| n as f64))
}

pub fn parse_broker_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::BrokerConfig {
    let mut cfg = BrokerConfig::default();
    if let Some(v) = s_val(&doc, "broker", "host") {
        cfg.host = v;
    }
    if let Some(v) = i_val(&doc, "broker", "port") {
        cfg.port = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker", "broker_id") {
        cfg.broker_id = v as isize;
    }
    if let Some(v) = s_val(&doc, "broker", "cluster_id") {
        cfg.cluster_id = v;
    }
    if let Some(v) = s_val(&doc, "broker", "advertised_host") {
        cfg.advertised_host = v;
    }
    if let Some(v) = i_val(&doc, "broker", "max_connections") {
        cfg.max_connections = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker", "max_request_size") {
        cfg.max_request_size = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker", "request_timeout_ms") {
        cfg.request_timeout_ms = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker", "idle_timeout_ms") {
        cfg.idle_timeout_ms = v as isize;
    }
    if let Some(v) = cli_args.get("broker-port").or_else(|| cli_args.get("port")) {
        if let Ok(n) = v.parse() {
            cfg.port = n;
        }
    }
    if let Some(v) = cli_args.get("broker-host").or_else(|| cli_args.get("host")) {
        cfg.host = v.clone();
    }
    if let Some(v) = cli_args.get("advertised-host") {
        cfg.advertised_host = v.clone();
    }
    if let Some(v) = cli_args.get("broker-id") {
        if let Ok(n) = v.parse() {
            cfg.broker_id = n;
        }
    }
    if let Some(v) = cli_args.get("cluster-id") {
        cfg.cluster_id = v.clone();
    }
    cfg.rate_limit = parse_rate_limit_config(doc);
    cfg
}

pub fn parse_rate_limit_config(doc: serde_json::Value) -> crate::config::RateLimitConfig {
    let mut cfg = RateLimitConfig::default();
    if let Some(v) = b_val(&doc, "broker.rate_limit", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = i_val(&doc, "broker.rate_limit", "max_requests_per_sec") {
        cfg.max_requests_per_sec = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker.rate_limit", "max_bytes_per_sec") {
        cfg.max_bytes_per_sec = v;
    }
    if let Some(v) = i_val(&doc, "broker.rate_limit", "per_ip_max_requests_per_sec") {
        cfg.per_ip_max_requests_per_sec = v as isize;
    }
    if let Some(v) = i_val(&doc, "broker.rate_limit", "per_ip_max_connections") {
        cfg.per_ip_max_connections = v as isize;
    }
    if let Some(v) = f_val(&doc, "broker.rate_limit", "burst_multiplier") {
        cfg.burst_multiplier = v;
    }
    if let Some(v) = i_val(&doc, "broker.rate_limit", "window_ms") {
        cfg.window_ms = v as isize;
    }
    cfg
}

pub fn parse_rest_config(
    _cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::RestConfig {
    let mut cfg = RestConfig::default();
    if let Some(v) = b_val(&doc, "rest", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = s_val(&doc, "rest", "host") {
        cfg.host = v;
    }
    if let Some(v) = i_val(&doc, "rest", "port") {
        cfg.port = v as isize;
    }
    if let Some(v) = i_val(&doc, "rest", "max_connections") {
        cfg.max_connections = v as isize;
    }
    if let Some(v) = s_val(&doc, "rest", "static_dir") {
        cfg.static_dir = v;
    }
    cfg
}

pub fn parse_grpc_config(
    _cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> crate::config::GrpcGatewayConfig {
    let mut cfg = GrpcGatewayConfig::default();
    if let Some(v) = b_val(&doc, "grpc", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = s_val(&doc, "grpc", "host") {
        cfg.host = v;
    }
    if let Some(v) = i_val(&doc, "grpc", "port") {
        cfg.port = v as isize;
    }
    if let Some(v) = i_val(&doc, "grpc", "max_connections") {
        cfg.max_connections = v as isize;
    }
    if let Some(v) = i_val(&doc, "grpc", "max_message_size") {
        cfg.max_message_size = v as isize;
    }
    cfg
}

pub fn parse_s3_base_fields(
    _src: crate::config::ConfigSource,
    doc: serde_json::Value,
) -> crate::config::S3StorageConfig {
    let mut cfg = S3StorageConfig::default();
    if let Some(v) = s_val(&doc, "storage.s3", "endpoint") {
        cfg.endpoint = v;
    }
    if let Some(v) = s_val(&doc, "storage.s3", "bucket") {
        cfg.bucket = v;
    }
    if let Some(v) = s_val(&doc, "storage.s3", "access_key") {
        cfg.access_key = v;
    }
    if let Some(v) = s_val(&doc, "storage.s3", "secret_key") {
        cfg.secret_key = v;
    }
    if let Some(v) = s_val(&doc, "storage.s3", "region") {
        cfg.region = v;
    }
    if let Some(v) = s_val(&doc, "storage.s3", "prefix") {
        cfg.prefix = v;
    }
    cfg
}

pub fn apply_s3_endpoint_default(_s3: crate::config::S3StorageConfig) {}

pub fn parse_s3_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> Result<crate::config::S3StorageConfig, String> {
    let src = crate::config::ConfigSource {
        cli_args,
        doc: doc.clone(),
    };
    Ok(parse_s3_base_fields(src, doc))
}

pub fn parse_iceberg_sub_config(_s3: crate::config::S3StorageConfig, _doc: serde_json::Value) {}

pub fn parse_storage_config(
    cli_args: std::collections::HashMap<String, String>,
    doc: serde_json::Value,
) -> Result<crate::config::StorageConfig, String> {
    let mut cfg = StorageConfig::default();
    if let Some(v) = s_val(&doc, "storage", "engine") {
        cfg.engine = v;
    }
    if let Some(v) = cli_args.get("storage-engine") {
        cfg.engine = v.clone();
    }
    if let Some(v) = i_val(&doc, "storage.memory", "max_memory_mb") {
        cfg.memory.max_memory_mb = v as isize;
    }
    if let Some(v) = i_val(&doc, "storage.memory", "segment_size_bytes") {
        cfg.memory.segment_size_bytes = v as isize;
    }
    cfg.s3 = parse_s3_config(cli_args.clone(), doc.clone())?;
    if let Some(v) = s_val(&doc, "storage.postgres", "host") {
        cfg.postgres.host = v;
    }
    if let Some(v) = i_val(&doc, "storage.postgres", "port") {
        cfg.postgres.port = v as isize;
    }
    if let Some(v) = s_val(&doc, "storage.postgres", "database") {
        cfg.postgres.database = v;
    }
    if let Some(v) = s_val(&doc, "storage.postgres", "user") {
        cfg.postgres.user = v;
    }
    if let Some(v) = s_val(&doc, "storage.postgres", "password") {
        cfg.postgres.password = v;
    }
    Ok(cfg)
}

pub fn parse_schema_registry_config(doc: serde_json::Value) -> crate::config::SchemaRegistryConfig {
    let mut cfg = SchemaRegistryConfig::default();
    if let Some(v) = b_val(&doc, "schema_registry", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = s_val(&doc, "schema_registry", "topic") {
        cfg.topic = v;
    }
    cfg
}

pub fn parse_observability_config(doc: serde_json::Value) -> crate::config::ObservabilityConfig {
    let mut cfg = ObservabilityConfig::default();
    if let Some(v) = b_val(&doc, "observability.otel", "enabled") {
        cfg.otel.enabled = v;
    }
    if let Some(v) = s_val(&doc, "observability.otel", "service_name") {
        cfg.otel.service_name = v;
    }
    if let Some(v) = s_val(&doc, "observability.otel", "otlp_endpoint") {
        cfg.otel.otlp_endpoint = v;
    }
    cfg.metrics = parse_metrics_config(doc.clone());
    if let Some(v) = b_val(&doc, "observability.logging", "enabled") {
        cfg.logging.enabled = v;
    }
    if let Some(v) = s_val(&doc, "observability.logging", "level") {
        cfg.logging.level = v;
    }
    if let Some(v) = s_val(&doc, "observability.logging", "format") {
        cfg.logging.format = v;
    }
    if let Some(v) = s_val(&doc, "observability.logging", "output") {
        cfg.logging.output = v;
    }
    cfg.tracing = parse_tracing_config(doc);
    cfg
}

pub fn parse_metrics_config(doc: serde_json::Value) -> crate::config::MetricsConfig {
    let mut cfg = MetricsConfig::default();
    if let Some(v) = b_val(&doc, "observability.metrics", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = s_val(&doc, "observability.metrics", "exporter") {
        cfg.exporter = v;
    }
    if let Some(v) = i_val(&doc, "observability.metrics", "prometheus_port") {
        cfg.prometheus_port = v as isize;
    }
    cfg
}

pub fn parse_tracing_config(doc: serde_json::Value) -> crate::config::TracingConfig {
    let mut cfg = TracingConfig::default();
    if let Some(v) = b_val(&doc, "observability.tracing", "enabled") {
        cfg.enabled = v;
    }
    if let Some(v) = f_val(&doc, "observability.tracing", "sample_rate") {
        cfg.sample_rate = v;
    }
    if let Some(v) = s_val(&doc, "observability.tracing", "sampler") {
        cfg.sampler = v;
    }
    cfg
}
