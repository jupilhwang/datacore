// Configuration validation.

impl crate::config::Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.broker.host.is_empty() {
            return Err("broker.host must not be empty".to_string());
        }
        if self.broker.port <= 0 || self.broker.port > 65535 {
            return Err(format!("broker.port out of range: {}", self.broker.port));
        }
        if self.broker.broker_id < 0 {
            return Err("broker.broker_id must be non-negative".to_string());
        }
        let engine = self.get_storage_engine();
        if !matches!(engine.as_str(), "memory" | "s3" | "postgres" | "postgresql") {
            return Err(format!("unsupported storage engine: {}", engine));
        }
        if self.storage.memory.max_memory_mb <= 0 {
            return Err("storage.memory.max_memory_mb must be positive".to_string());
        }
        self.validate_rate_limit()
    }
    pub fn validate_rate_limit(&self) -> Result<(), String> {
        let rl = &self.broker.rate_limit;
        if rl.max_requests_per_sec < 0 || rl.max_bytes_per_sec < 0 {
            return Err("rate limit values must be non-negative".to_string());
        }
        if rl.burst_multiplier < 1.0 {
            return Err("rate_limit.burst_multiplier must be >= 1.0".to_string());
        }
        if rl.window_ms <= 0 {
            return Err("rate_limit.window_ms must be positive".to_string());
        }
        Ok(())
    }
}
