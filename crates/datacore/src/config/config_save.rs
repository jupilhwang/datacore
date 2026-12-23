// Configuration TOML serialization.

impl crate::config::Config {
    pub fn save(&self, path: String) -> Result<(), String> {
        let mut s = String::new();
        s.push_str("[broker]\n");
        s.push_str(&format!(
            "host = \"{}\"\n",
            escape_toml_string(self.broker.host.clone())
        ));
        s.push_str(&format!("port = {}\n", self.broker.port));
        s.push_str(&format!("broker_id = {}\n", self.broker.broker_id));
        s.push_str(&format!(
            "cluster_id = \"{}\"\n",
            escape_toml_string(self.broker.cluster_id.clone())
        ));
        s.push_str(&format!(
            "advertised_host = \"{}\"\n",
            escape_toml_string(self.broker.advertised_host.clone())
        ));
        s.push_str(&format!(
            "max_connections = {}\n",
            self.broker.max_connections
        ));
        s.push_str(&format!(
            "max_request_size = {}\n",
            self.broker.max_request_size
        ));
        s.push_str(&format!(
            "request_timeout_ms = {}\n",
            self.broker.request_timeout_ms
        ));
        s.push_str(&format!(
            "idle_timeout_ms = {}\n",
            self.broker.idle_timeout_ms
        ));
        s.push_str("\n[broker.rate_limit]\n");
        s.push_str(&format!("enabled = {}\n", self.broker.rate_limit.enabled));
        s.push_str(&format!(
            "max_requests_per_sec = {}\n",
            self.broker.rate_limit.max_requests_per_sec
        ));
        s.push_str(&format!(
            "max_bytes_per_sec = {}\n",
            self.broker.rate_limit.max_bytes_per_sec
        ));
        s.push_str(&format!(
            "per_ip_max_requests_per_sec = {}\n",
            self.broker.rate_limit.per_ip_max_requests_per_sec
        ));
        s.push_str(&format!(
            "per_ip_max_connections = {}\n",
            self.broker.rate_limit.per_ip_max_connections
        ));
        s.push_str(&format!(
            "burst_multiplier = {}\n",
            self.broker.rate_limit.burst_multiplier
        ));
        s.push_str(&format!(
            "window_ms = {}\n",
            self.broker.rate_limit.window_ms
        ));
        s.push_str("\n[rest]\n");
        s.push_str(&format!("enabled = {}\n", self.rest.enabled));
        s.push_str(&format!(
            "host = \"{}\"\n",
            escape_toml_string(self.rest.host.clone())
        ));
        s.push_str(&format!("port = {}\n", self.rest.port));
        s.push_str(&format!(
            "max_connections = {}\n",
            self.rest.max_connections
        ));
        s.push_str(&format!(
            "static_dir = \"{}\"\n",
            escape_toml_string(self.rest.static_dir.clone())
        ));
        s.push_str("\n[grpc]\n");
        s.push_str(&format!("enabled = {}\n", self.grpc.enabled));
        s.push_str(&format!(
            "host = \"{}\"\n",
            escape_toml_string(self.grpc.host.clone())
        ));
        s.push_str(&format!("port = {}\n", self.grpc.port));
        s.push_str(&format!(
            "max_connections = {}\n",
            self.grpc.max_connections
        ));
        s.push_str(&format!(
            "max_message_size = {}\n",
            self.grpc.max_message_size
        ));
        s.push_str("\n[storage]\n");
        s.push_str(&format!(
            "engine = \"{}\"\n",
            escape_toml_string(self.storage.engine.clone())
        ));
        s.push_str("\n[storage.memory]\n");
        s.push_str(&format!(
            "max_memory_mb = {}\n",
            self.storage.memory.max_memory_mb
        ));
        s.push_str(&format!(
            "segment_size_bytes = {}\n",
            self.storage.memory.segment_size_bytes
        ));
        s.push_str("\n[storage.s3]\n");
        s.push_str(&format!(
            "endpoint = \"{}\"\n",
            escape_toml_string(self.storage.s3.endpoint.clone())
        ));
        s.push_str(&format!(
            "bucket = \"{}\"\n",
            escape_toml_string(self.storage.s3.bucket.clone())
        ));
        s.push_str(&format!(
            "region = \"{}\"\n",
            escape_toml_string(self.storage.s3.region.clone())
        ));
        s.push_str(&format!(
            "prefix = \"{}\"\n",
            escape_toml_string(self.storage.s3.prefix.clone())
        ));
        s.push_str("\n[storage.postgres]\n");
        s.push_str(&format!(
            "host = \"{}\"\n",
            escape_toml_string(self.storage.postgres.host.clone())
        ));
        s.push_str(&format!("port = {}\n", self.storage.postgres.port));
        s.push_str(&format!(
            "database = \"{}\"\n",
            escape_toml_string(self.storage.postgres.database.clone())
        ));
        s.push_str(&format!(
            "user = \"{}\"\n",
            escape_toml_string(self.storage.postgres.user.clone())
        ));
        s.push_str("\n[schema_registry]\n");
        s.push_str(&format!("enabled = {}\n", self.schema_registry.enabled));
        s.push_str(&format!(
            "topic = \"{}\"\n",
            escape_toml_string(self.schema_registry.topic.clone())
        ));
        s.push_str("\n[observability.logging]\n");
        s.push_str(&format!(
            "enabled = {}\n",
            self.observability.logging.enabled
        ));
        s.push_str(&format!(
            "level = \"{}\"\n",
            escape_toml_string(self.observability.logging.level.clone())
        ));
        s.push_str(&format!(
            "format = \"{}\"\n",
            escape_toml_string(self.observability.logging.format.clone())
        ));
        s.push_str(&format!(
            "output = \"{}\"\n",
            escape_toml_string(self.observability.logging.output.clone())
        ));
        std::fs::write(&path, s).map_err(|e| format!("failed to write config '{}': {}", path, e))
    }
    pub fn save_broker_section(&self, _b: serde_json::Value) {}
    pub fn save_rest_section(&self, _b: serde_json::Value) {}
    pub fn save_grpc_section(&self, _b: serde_json::Value) {}
    pub fn save_storage_section(&self, _b: serde_json::Value) {}
    pub fn save_s3_section(&self, _b: serde_json::Value) {}
    pub fn save_postgres_section(&self, _b: serde_json::Value) {}
    pub fn save_schema_registry_section(&self, _b: serde_json::Value) {}
    pub fn save_observability_section(&self, _b: serde_json::Value) {}
}

pub fn escape_toml_string(s: String) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ => out.push(c),
        }
    }
    out
}
