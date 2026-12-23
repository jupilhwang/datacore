// Runtime configuration loading for the Rust broker.
// Types are generated from src/config/config_types.v; this module implements
// defaults and TOML/CLI/env overrides.

use crate::config::config_types::*;

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_requests_per_sec: default_rate_limit_max_requests_per_sec as isize,
            max_bytes_per_sec: default_rate_limit_max_bytes_per_sec,
            per_ip_max_requests_per_sec: default_rate_limit_per_ip_max_requests_per_sec as isize,
            per_ip_max_connections: default_rate_limit_per_ip_max_connections as isize,
            burst_multiplier: default_rate_limit_burst_multiplier,
            window_ms: default_rate_limit_window_ms as isize,
        }
    }
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 9092,
            broker_id: 1,
            cluster_id: "datacore-cluster".to_string(),
            max_connections: default_max_connections as isize,
            max_request_size: default_max_request_size as isize,
            request_timeout_ms: default_request_timeout_ms as isize,
            idle_timeout_ms: default_idle_timeout_ms as isize,
            advertised_host: "127.0.0.1".to_string(),
            rate_limit: RateLimitConfig::default(),
        }
    }
}

impl Default for GrpcGatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: "0.0.0.0".to_string(),
            port: 9094,
            max_connections: 1000,
            max_message_size: default_grpc_max_message_size as isize,
        }
    }
}

impl Default for RestConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: "0.0.0.0".to_string(),
            port: 8080,
            max_connections: default_rest_max_connections as isize,
            static_dir: String::new(),
            sse_heartbeat_interval_ms: default_sse_heartbeat_interval_ms as isize,
            sse_connection_timeout_ms: default_sse_connection_timeout_ms as isize,
            ws_max_message_size: default_ws_max_message_size as isize,
            ws_ping_interval_ms: default_ws_ping_interval_ms as isize,
        }
    }
}

impl Default for MemoryStorageConfig {
    fn default() -> Self {
        Self {
            max_memory_mb: default_max_memory_mb as isize,
            segment_size_bytes: default_max_partition_size as isize,
        }
    }
}

impl Default for S3StorageConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: String::new(),
            access_key: String::new(),
            secret_key: String::new(),
            region: "us-east-1".to_string(),
            prefix: String::new(),
            timezone: "UTC".to_string(),
            batch_timeout_ms: 100,
            batch_max_bytes: default_s3_batch_max_bytes,
            min_flush_bytes: default_min_flush_bytes as isize,
            max_flush_skip_count: 10,
            compaction_interval_ms: default_compaction_interval_ms as isize,
            target_segment_bytes: default_target_segment_bytes,
            index_cache_ttl_ms: default_index_cache_ttl_ms as isize,
            offset_batch_enabled: true,
            offset_flush_interval_ms: 1000,
            offset_flush_threshold_count: 100,
            index_batch_size: 100,
            index_flush_interval_ms: 1000,
            sync_linger_ms: 0,
            use_server_side_copy: false,
            iceberg_enabled: false,
            iceberg_format: "parquet".to_string(),
            iceberg_compression: "snappy".to_string(),
            iceberg_write_mode: "append".to_string(),
            iceberg_partition_by: Vec::new(),
            iceberg_max_rows_per_file: default_iceberg_max_rows_per_file as isize,
            iceberg_max_file_size_mb: 512,
            iceberg_schema_evolution: false,
            iceberg_format_version: 2,
        }
    }
}

impl Default for PostgresStorageConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: 5432,
            database: "datacore".to_string(),
            user: "datacore".to_string(),
            password: String::new(),
            pool_size: 10,
            sslmode: "disable".to_string(),
        }
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            engine: "memory".to_string(),
            memory: MemoryStorageConfig::default(),
            s3: S3StorageConfig::default(),
            postgres: PostgresStorageConfig::default(),
        }
    }
}

impl Default for SchemaRegistryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            topic: "__schemas".to_string(),
        }
    }
}

impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            service_name: "datacore".to_string(),
            service_version: "0.55.0".to_string(),
            instance_id: String::new(),
            environment: "production".to_string(),
            otlp_endpoint: "http://localhost:4317".to_string(),
            otlp_http_endpoint: String::new(),
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            exporter: "prometheus".to_string(),
            prometheus_endpoint: "/metrics".to_string(),
            prometheus_port: 9093,
            otlp_endpoint: String::new(),
            collection_interval: 15,
        }
    }
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            level: "info".to_string(),
            format: "json".to_string(),
            output: "stdout".to_string(),
            otlp_endpoint: String::new(),
            otlp_export: false,
            console_output: true,
            inject_trace_context: false,
        }
    }
}

impl Default for TracingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            otlp_endpoint: String::new(),
            sampler: "always_on".to_string(),
            sample_rate: 1.0,
            batch_timeout_ms: default_tracing_batch_timeout_ms as isize,
            max_batch_size: default_tracing_max_batch_size as isize,
            max_queue_size: default_tracing_max_queue_size as isize,
            max_attributes_per_span: default_tracing_max_per_span as isize,
            max_events_per_span: default_tracing_max_per_span as isize,
            max_links_per_span: default_tracing_max_per_span as isize,
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            otel: OtelConfig::default(),
            metrics: MetricsConfig::default(),
            logging: LoggingConfig::default(),
            tracing: TracingConfig::default(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            broker: BrokerConfig::default(),
            rest: RestConfig::default(),
            grpc: GrpcGatewayConfig::default(),
            storage: StorageConfig::default(),
            schema_registry: SchemaRegistryConfig::default(),
            observability: ObservabilityConfig::default(),
        }
    }
}

impl crate::config::Config {
    pub fn get_storage_engine(&self) -> String {
        self.storage.engine.to_lowercase()
    }

    pub fn is_s3_storage(&self) -> bool {
        self.get_storage_engine() == "s3"
    }

    pub fn is_metrics_enabled(&self) -> bool {
        self.observability.metrics.enabled
    }

    pub fn is_tracing_enabled(&self) -> bool {
        self.observability.tracing.enabled
    }
}

pub struct ConfigSource {
    pub cli_args: std::collections::HashMap<String, String>,
    pub doc: serde_json::Value,
}

impl ConfigSource {
    pub fn get_string(
        &self,
        cli_key: String,
        env_key: String,
        toml_key: String,
        default_val: String,
    ) -> String {
        if let Some(v) = self.cli_args.get(&cli_key) {
            return v.clone();
        }
        if !env_key.is_empty() {
            if let Ok(v) = std::env::var(&env_key) {
                return v;
            }
        }
        self.doc
            .get(&toml_key)
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or(default_val)
    }

    pub fn get_int(
        &self,
        cli_key: String,
        env_key: String,
        toml_key: String,
        default_val: isize,
    ) -> isize {
        if let Some(v) = self.cli_args.get(&cli_key) {
            if let Ok(n) = v.parse::<isize>() {
                return n;
            }
        }
        if !env_key.is_empty() {
            if let Ok(v) = std::env::var(&env_key) {
                if let Ok(n) = v.parse::<isize>() {
                    return n;
                }
            }
        }
        self.doc
            .get(&toml_key)
            .and_then(|v| v.as_i64())
            .map(|n| n as isize)
            .unwrap_or(default_val)
    }

    pub fn get_bool(
        &self,
        cli_key: String,
        env_key: String,
        toml_key: String,
        default_val: bool,
    ) -> bool {
        if let Some(v) = self.cli_args.get(&cli_key) {
            return v == "true" || v == "1";
        }
        if !env_key.is_empty() {
            if let Ok(v) = std::env::var(&env_key) {
                return v == "true" || v == "1";
            }
        }
        self.doc
            .get(&toml_key)
            .and_then(|v| v.as_bool())
            .unwrap_or(default_val)
    }
}

fn table<'a>(root: &'a toml::Table, path: &[&str]) -> Option<&'a toml::Table> {
    let mut cur = root.get(*path.first()?)?.as_table()?;
    for p in &path[1..] {
        cur = cur.get(*p)?.as_table()?;
    }
    Some(cur)
}

fn str_val(t: Option<&toml::Table>, key: &str) -> Option<String> {
    t?.get(key)?.as_str().map(str::to_string)
}

fn int_val(t: Option<&toml::Table>, key: &str) -> Option<i64> {
    t?.get(key)?.as_integer()
}

fn float_val(t: Option<&toml::Table>, key: &str) -> Option<f64> {
    let v = t?.get(key)?;
    v.as_float().or_else(|| v.as_integer().map(|n| n as f64))
}

fn bool_val(t: Option<&toml::Table>, key: &str) -> Option<bool> {
    t?.get(key)?.as_bool()
}

fn str_array_val(t: Option<&toml::Table>, key: &str) -> Option<Vec<String>> {
    let arr = t?.get(key)?.as_array()?;
    Some(
        arr.iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
    )
}

fn apply_overrides(cfg: &mut Config, cli: &std::collections::HashMap<String, String>) {
    let get = |keys: &[&str]| -> Option<String> { keys.iter().find_map(|k| cli.get(*k).cloned()) };
    if let Some(v) = get(&["broker-port", "port", "broker.port"]) {
        if let Ok(n) = v.parse() {
            cfg.broker.port = n;
        }
    }
    if let Some(v) = get(&["broker-host", "host", "broker.host"]) {
        cfg.broker.host = v;
    }
    if let Some(v) = get(&["advertised-host", "broker.advertised_host"]) {
        cfg.broker.advertised_host = v;
    }
    if let Some(v) = get(&["broker-id", "broker.broker_id"]) {
        if let Ok(n) = v.parse() {
            cfg.broker.broker_id = n;
        }
    }
    if let Some(v) = get(&["cluster-id", "broker.cluster_id"]) {
        cfg.broker.cluster_id = v;
    }
    if let Some(v) = get(&["storage-engine", "storage.engine"]) {
        cfg.storage.engine = v;
    }
    if let Some(v) = get(&["rest-port", "rest.port"]) {
        if let Ok(n) = v.parse() {
            cfg.rest.port = n;
        }
    }
    if let Some(v) = get(&["rest-enabled", "rest.enabled"]) {
        cfg.rest.enabled = v == "true" || v == "1";
    }
}

fn parse_table(path: &str) -> Result<toml::Table, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read config '{}': {}", path, e))?;
    content
        .parse::<toml::Table>()
        .map_err(|e| format!("failed to parse config '{}': {}", path, e))
}

fn from_table(root: &toml::Table) -> Config {
    let mut cfg = Config::default();
    let broker = table(root, &["broker"]);
    if let Some(v) = str_val(broker, "host") {
        cfg.broker.host = v;
    }
    if let Some(v) = int_val(broker, "port") {
        cfg.broker.port = v as isize;
    }
    if let Some(v) = int_val(broker, "broker_id") {
        cfg.broker.broker_id = v as isize;
    }
    if let Some(v) = str_val(broker, "cluster_id") {
        cfg.broker.cluster_id = v;
    }
    if let Some(v) = str_val(broker, "advertised_host") {
        cfg.broker.advertised_host = v;
    }
    if let Some(v) = int_val(broker, "max_connections") {
        cfg.broker.max_connections = v as isize;
    }
    if let Some(v) = int_val(broker, "max_request_size") {
        cfg.broker.max_request_size = v as isize;
    }
    if let Some(v) = int_val(broker, "request_timeout_ms") {
        cfg.broker.request_timeout_ms = v as isize;
    }
    if let Some(v) = int_val(broker, "idle_timeout_ms") {
        cfg.broker.idle_timeout_ms = v as isize;
    }
    let rl = table(root, &["broker", "rate_limit"]);
    if let Some(v) = bool_val(rl, "enabled") {
        cfg.broker.rate_limit.enabled = v;
    }
    if let Some(v) = int_val(rl, "max_requests_per_sec") {
        cfg.broker.rate_limit.max_requests_per_sec = v as isize;
    }
    if let Some(v) = int_val(rl, "max_bytes_per_sec") {
        cfg.broker.rate_limit.max_bytes_per_sec = v;
    }
    if let Some(v) = int_val(rl, "per_ip_max_requests_per_sec") {
        cfg.broker.rate_limit.per_ip_max_requests_per_sec = v as isize;
    }
    if let Some(v) = int_val(rl, "per_ip_max_connections") {
        cfg.broker.rate_limit.per_ip_max_connections = v as isize;
    }
    if let Some(v) = float_val(rl, "burst_multiplier") {
        cfg.broker.rate_limit.burst_multiplier = v;
    }
    if let Some(v) = int_val(rl, "window_ms") {
        cfg.broker.rate_limit.window_ms = v as isize;
    }

    let rest = table(root, &["rest"]);
    if let Some(v) = bool_val(rest, "enabled") {
        cfg.rest.enabled = v;
    }
    if let Some(v) = str_val(rest, "host") {
        cfg.rest.host = v;
    }
    if let Some(v) = int_val(rest, "port") {
        cfg.rest.port = v as isize;
    }
    if let Some(v) = int_val(rest, "max_connections") {
        cfg.rest.max_connections = v as isize;
    }
    if let Some(v) = str_val(rest, "static_dir") {
        cfg.rest.static_dir = v;
    }

    let storage = table(root, &["storage"]);
    if let Some(v) = str_val(storage, "engine") {
        cfg.storage.engine = v;
    }
    let mem = table(root, &["storage", "memory"]);
    if let Some(v) = int_val(mem, "max_memory_mb") {
        cfg.storage.memory.max_memory_mb = v as isize;
    }
    if let Some(v) = int_val(mem, "segment_size_bytes") {
        cfg.storage.memory.segment_size_bytes = v as isize;
    }
    let s3 = table(root, &["storage", "s3"]);
    if let Some(v) = str_val(s3, "endpoint") {
        cfg.storage.s3.endpoint = v;
    }
    if let Some(v) = str_val(s3, "bucket") {
        cfg.storage.s3.bucket = v;
    }
    if let Some(v) = str_val(s3, "access_key") {
        cfg.storage.s3.access_key = v;
    }
    if let Some(v) = str_val(s3, "secret_key") {
        cfg.storage.s3.secret_key = v;
    }
    if let Some(v) = str_val(s3, "region") {
        cfg.storage.s3.region = v;
    }
    if let Some(v) = str_val(s3, "prefix") {
        cfg.storage.s3.prefix = v;
    }
    if let Some(v) = bool_val(s3, "iceberg_enabled") {
        cfg.storage.s3.iceberg_enabled = v;
    }
    let pg = table(root, &["storage", "postgres"]);
    if let Some(v) = str_val(pg, "host") {
        cfg.storage.postgres.host = v;
    }
    if let Some(v) = int_val(pg, "port") {
        cfg.storage.postgres.port = v as isize;
    }
    if let Some(v) = str_val(pg, "database") {
        cfg.storage.postgres.database = v;
    }
    if let Some(v) = str_val(pg, "user") {
        cfg.storage.postgres.user = v;
    }
    if let Some(v) = str_val(pg, "password") {
        cfg.storage.postgres.password = v;
    }
    if let Some(v) = int_val(pg, "pool_size") {
        cfg.storage.postgres.pool_size = v as isize;
    }
    if let Some(v) = str_val(pg, "sslmode") {
        cfg.storage.postgres.sslmode = v;
    }

    let schema = table(root, &["schema_registry"]);
    if let Some(v) = bool_val(schema, "enabled") {
        cfg.schema_registry.enabled = v;
    }
    if let Some(v) = str_val(schema, "topic") {
        cfg.schema_registry.topic = v;
    }

    let otel = table(root, &["observability", "otel"]);
    if let Some(v) = bool_val(otel, "enabled") {
        cfg.observability.otel.enabled = v;
    }
    if let Some(v) = str_val(otel, "service_name") {
        cfg.observability.otel.service_name = v;
    }
    if let Some(v) = str_val(otel, "otlp_endpoint") {
        cfg.observability.otel.otlp_endpoint = v;
    }
    let metrics = table(root, &["observability", "metrics"]);
    if let Some(v) = bool_val(metrics, "enabled") {
        cfg.observability.metrics.enabled = v;
    }
    if let Some(v) = str_val(metrics, "exporter") {
        cfg.observability.metrics.exporter = v;
    }
    if let Some(v) = int_val(metrics, "prometheus_port") {
        cfg.observability.metrics.prometheus_port = v as isize;
    }
    let logging = table(root, &["observability", "logging"]);
    if let Some(v) = bool_val(logging, "enabled") {
        cfg.observability.logging.enabled = v;
    }
    if let Some(v) = str_val(logging, "level") {
        cfg.observability.logging.level = v;
    }
    if let Some(v) = str_val(logging, "format") {
        cfg.observability.logging.format = v;
    }
    if let Some(v) = str_val(logging, "output") {
        cfg.observability.logging.output = v;
    }
    let tracing = table(root, &["observability", "tracing"]);
    if let Some(v) = bool_val(tracing, "enabled") {
        cfg.observability.tracing.enabled = v;
    }
    if let Some(v) = float_val(tracing, "sample_rate") {
        cfg.observability.tracing.sample_rate = v;
    }
    if let Some(v) = str_array_val(tracing, "unused") {
        let _ = v;
    }
    cfg
}

pub fn load_config(path: String) -> Result<crate::config::Config, String> {
    load_config_with_args(path, std::collections::HashMap::new())
}

pub fn load_config_with_args(
    path: String,
    cli_args: std::collections::HashMap<String, String>,
) -> Result<crate::config::Config, String> {
    let root = parse_table(&path)?;
    let mut cfg = from_table(&root);
    apply_overrides(&mut cfg, &cli_args);
    Ok(cfg)
}

pub fn load_default_config_with_overrides(
    cli_args: std::collections::HashMap<String, String>,
) -> Result<crate::config::Config, String> {
    let mut cfg = Config::default();
    apply_overrides(&mut cfg, &cli_args);
    Ok(cfg)
}

pub fn get_string(doc: serde_json::Value, key: String, default_val: String) -> String {
    doc.get(&key)
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or(default_val)
}

pub fn get_int(doc: serde_json::Value, key: String, default_val: isize) -> isize {
    doc.get(&key)
        .and_then(|v| v.as_i64())
        .map(|n| n as isize)
        .unwrap_or(default_val)
}

pub fn get_i64(doc: serde_json::Value, key: String, default_val: i64) -> i64 {
    doc.get(&key)
        .and_then(|v| v.as_i64())
        .unwrap_or(default_val)
}

pub fn get_f64(doc: serde_json::Value, key: String, default_val: f64) -> f64 {
    doc.get(&key)
        .and_then(|v| v.as_f64())
        .unwrap_or(default_val)
}

pub fn get_bool(doc: serde_json::Value, key: String, default_val: bool) -> bool {
    doc.get(&key)
        .and_then(|v| v.as_bool())
        .unwrap_or(default_val)
}
