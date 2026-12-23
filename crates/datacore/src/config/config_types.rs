// @generated from src/config/config_types.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub const default_max_request_size: i64 = 104857600;

pub const default_max_partition_size: i64 = 1073741824;

pub const default_grpc_max_message_size: i64 = 4194304;

pub const default_ws_max_message_size: i64 = 1048576;

pub const default_s3_batch_max_bytes: i64 = 4096000;

pub const default_min_flush_bytes: i64 = 65536;

pub const default_target_segment_bytes: i64 = 104857600;

pub const default_max_memory_mb: i64 = 20480;

pub const default_max_connections: i64 = 10000;

pub const default_rest_max_connections: i64 = 1000;

pub const default_rate_limit_max_requests_per_sec: i64 = 1000;

pub const default_rate_limit_max_bytes_per_sec: i64 = 104857600;

pub const default_rate_limit_per_ip_max_requests_per_sec: i64 = 200;

pub const default_rate_limit_per_ip_max_connections: i64 = 50;

pub const default_rate_limit_burst_multiplier: f64 = 1.5;

pub const default_rate_limit_window_ms: i64 = 1000;

pub const default_request_timeout_ms: i64 = 30000;

pub const default_idle_timeout_ms: i64 = 600000;

pub const default_sse_heartbeat_interval_ms: i64 = 15000;

pub const default_sse_connection_timeout_ms: i64 = 3600000;

pub const default_ws_ping_interval_ms: i64 = 30000;

pub const default_compaction_interval_ms: i64 = 60000;

pub const default_index_cache_ttl_ms: i64 = 60000;

pub const default_tracing_batch_timeout_ms: i64 = 5000;

pub const default_iceberg_max_rows_per_file: i64 = 1000000;

pub const default_tracing_max_batch_size: i64 = 512;

pub const default_tracing_max_queue_size: i64 = 2048;

pub const default_tracing_max_per_span: i64 = 128;

pub struct Config {
    pub broker: BrokerConfig,
    pub rest: RestConfig,
    pub grpc: GrpcGatewayConfig,
    pub storage: StorageConfig,
    pub schema_registry: SchemaRegistryConfig,
    pub observability: ObservabilityConfig,
}

pub struct BrokerConfig {
    pub host: String,
    pub port: i32,
    pub broker_id: i32,
    pub cluster_id: String,
    pub max_connections: i32,
    pub max_request_size: i32,
    pub request_timeout_ms: i32,
    pub idle_timeout_ms: i32,
    pub advertised_host: String,
    pub rate_limit: RateLimitConfig,
}

pub struct RateLimitConfig {
    pub enabled: bool,
    pub max_requests_per_sec: i32,
    pub max_bytes_per_sec: i64,
    pub per_ip_max_requests_per_sec: i32,
    pub per_ip_max_connections: i32,
    pub burst_multiplier: f64,
    pub window_ms: i32,
}

pub struct GrpcGatewayConfig {
    pub enabled: bool,
    pub host: String,
    pub port: i32,
    pub max_connections: i32,
    pub max_message_size: i32,
}

pub struct RestConfig {
    pub enabled: bool,
    pub host: String,
    pub port: i32,
    pub max_connections: i32,
    pub static_dir: String,
    pub sse_heartbeat_interval_ms: i32,
    pub sse_connection_timeout_ms: i32,
    pub ws_max_message_size: i32,
    pub ws_ping_interval_ms: i32,
}

pub struct StorageConfig {
    pub engine: String,
    pub memory: MemoryStorageConfig,
    pub s3: S3StorageConfig,
    pub postgres: PostgresStorageConfig,
}

pub struct MemoryStorageConfig {
    pub max_memory_mb: i32,
    pub segment_size_bytes: i32,
}

pub struct S3StorageConfig {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub prefix: String,
    pub timezone: String,
    pub batch_timeout_ms: i32,
    pub batch_max_bytes: i64,
    pub min_flush_bytes: i32,
    pub max_flush_skip_count: i32,
    pub compaction_interval_ms: i32,
    pub target_segment_bytes: i64,
    pub index_cache_ttl_ms: i32,
    pub offset_batch_enabled: bool,
    pub offset_flush_interval_ms: i32,
    pub offset_flush_threshold_count: i32,
    pub index_batch_size: i32,
    pub index_flush_interval_ms: i32,
    pub sync_linger_ms: i32,
    pub use_server_side_copy: bool,
    pub iceberg_enabled: bool,
    pub iceberg_format: String,
    pub iceberg_compression: String,
    pub iceberg_write_mode: String,
    pub iceberg_partition_by: Vec<String>,
    pub iceberg_max_rows_per_file: i32,
    pub iceberg_max_file_size_mb: i32,
    pub iceberg_schema_evolution: bool,
    pub iceberg_format_version: i32,
}

pub struct PostgresStorageConfig {
    pub host: String,
    pub port: i32,
    pub database: String,
    pub user: String,
    pub password: String,
    pub pool_size: i32,
    pub sslmode: String,
}

pub struct SchemaRegistryConfig {
    pub enabled: bool,
    pub topic: String,
}

pub struct ObservabilityConfig {
    pub otel: OtelConfig,
    pub metrics: MetricsConfig,
    pub logging: LoggingConfig,
    pub tracing: TracingConfig,
}

pub struct OtelConfig {
    pub enabled: bool,
    pub service_name: String,
    pub service_version: String,
    pub instance_id: String,
    pub environment: String,
    pub otlp_endpoint: String,
    pub otlp_http_endpoint: String,
}

pub struct MetricsConfig {
    pub enabled: bool,
    pub exporter: String,
    pub prometheus_endpoint: String,
    pub prometheus_port: i32,
    pub otlp_endpoint: String,
    pub collection_interval: i32,
}

pub struct LoggingConfig {
    pub enabled: bool,
    pub level: String,
    pub format: String,
    pub output: String,
    pub otlp_endpoint: String,
    pub otlp_export: bool,
    pub console_output: bool,
    pub inject_trace_context: bool,
}

pub struct TracingConfig {
    pub enabled: bool,
    pub otlp_endpoint: String,
    pub sampler: String,
    pub sample_rate: f64,
    pub batch_timeout_ms: i32,
    pub max_batch_size: i32,
    pub max_queue_size: i32,
    pub max_attributes_per_span: i32,
    pub max_events_per_span: i32,
    pub max_links_per_span: i32,
}
